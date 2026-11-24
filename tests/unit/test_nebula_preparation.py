"""Prepare the one-GPU design without borrowing Ecetesla settings or submitting work."""

from collections import Counter
from contextlib import redirect_stderr, redirect_stdout
from copy import deepcopy
import io
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from spark_llm_summarization.artifacts import file_sha256, read_json
from spark_llm_summarization.config import load_config
from spark_llm_summarization.experiments import cli
from spark_llm_summarization.experiments.analysis import summarize_campaign
from spark_llm_summarization.experiments.nebula_admission import admission_inputs
from spark_llm_summarization.experiments.catalog import (
    load_catalog,
    make_fields,
    resolve_study,
    study_settings,
)
from spark_llm_summarization.experiments.preparation import load_instances
from spark_llm_summarization.experiments.runner import freeze_campaign, load_campaign
from spark_llm_summarization.measurement.summary_validation import _acceptance_decisions


ROOT = Path(__file__).resolve().parents[2]
PRESET = "nebula-input-shape"


class NebulaPreparationTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="nebula preparation ")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        (self.root / "configs").symlink_to(ROOT / "configs", target_is_directory=True)
        self.env_file = self.root / "personal.env"
        self.env_file.write_text(
            'SERVER="tesla@ecetesla1"\n'
            'SSH_KEY="/personal/tesla-key"\n'
            'REMOTE_CODE="/tesla/tools"\n'
            'REMOTE_PYTHON="/tesla/driver/python"\n'
            'WORKER_PYTHON="/tesla/worker/python"\n'
            'MODEL_CACHE="/tesla/cache"\n'
            'REMOTE_STUDIES_ROOT="/tesla/studies"\n'
            'LOCAL_STUDIES_ROOT="results/experiments"\n'
        )
        self.output, self.errors = io.StringIO(), io.StringIO()

    def invoke(self, *arguments):
        with redirect_stdout(self.output), redirect_stderr(self.errors):
            return cli.main(
                ["--root", str(self.root), "--env-file", str(self.env_file), *arguments]
            )

    def test_platform_binding_preserves_personal_settings_and_the_af_destination(self):
        profiles = load_catalog(ROOT)
        personal = {
            "SERVER": "tesla@ecetesla1",
            "SSH_KEY": "/personal/tesla-key",
            "WORKER_PYTHON": "/tesla/python",
            "MODEL_CACHE": "/tesla/cache",
            "REMOTE_STUDIES_ROOT": "/tesla/studies",
            "LOCAL_STUDIES_ROOT": "results/experiments",
        }
        before = deepcopy(personal)
        settings = study_settings(profiles[PRESET], personal)
        nebula = resolve_study(self.root, profiles[PRESET], personal)
        af = resolve_study(self.root, profiles["af"], personal)

        self.assertEqual(personal, before)
        self.assertEqual(settings["SERVER"], "course-group6")
        self.assertEqual(settings["SSH_KEY"], "")
        self.assertTrue(settings["WORKER_PYTHON"].startswith("/home/group6/"))
        self.assertTrue(settings["MODEL_CACHE"].startswith("/home/group6/"))
        self.assertEqual(
            nebula.remote_study, "/home/group6/spark-llm/runs/nebula-input-shape"
        )
        self.assertEqual(af.remote_study, "/tesla/studies/af-natural-20261103")
        self.assertNotEqual(nebula.local_study, af.local_study)
        self.assertEqual(study_settings(profiles["af"], personal), personal)
        self.assertEqual(make_fields(ROOT, PRESET), "- - - -")

    def test_document_window_followup_freezes_matched_conditions_and_queue_inputs(self):
        with patch.object(cli, "project_command") as remote:
            status = self.invoke("prepare", "nebula-document-window", "--local-only")

        self.assertEqual(status, 0, self.errors.getvalue())
        remote.assert_not_called()

        (study,) = (self.root / "results/experiments").glob("nebula-document-window-*")
        campaign = study / "input-shape"
        plan, identity = admission_inputs(study)
        requirements = read_json(study / "checks/input-shape-required-pairs.json")

        self.assertEqual(len(plan["order"]), 12)
        self.assertEqual(identity["campaign_id"], plan["campaign_id"])
        self.assertEqual(
            len({row["assignments_sha256"] for row in plan["conditions"]}), 1
        )
        self.assertEqual(
            requirements["comparisons"],
            [
                [f"r{rep:03d}-window-2", f"r{rep:03d}-window-{window}"]
                for window in (4, 8, 42)
                for rep in (1, 2, 3)
            ],
        )

        windows, controls = [], []
        for condition in plan["conditions"]:
            config = read_json(campaign / condition["config"])
            windows.append(config["batching"].pop("max_inflight_documents"))
            controls.append(config)

        self.assertEqual(windows, [2, 4, 8, 42])
        self.assertTrue(all(config == controls[0] for config in controls))
        (comparison,) = summarize_campaign(campaign)["admission_window_comparisons"]
        self.assertFalse(comparison["complete"])
        self.assertEqual(comparison["windows"], windows)
        self.assertEqual(
            [row["completed_repetitions"] for row in comparison["contrasts"]],
            [0, 0, 0],
        )

    def test_document_streaming_freezes_three_jobs_with_saved_reference(self):
        (self.root / "evidence").symlink_to(ROOT / "evidence", target_is_directory=True)
        with patch.object(cli, "project_command") as remote:
            status = self.invoke("prepare", "nebula-document-streaming", "--local-only")

        self.assertEqual(status, 0, self.errors.getvalue())
        remote.assert_not_called()

        (study,) = (self.root / "results/experiments").glob("nebula-document-streaming-*")
        campaign = study / "input-shape"
        plan, _ = admission_inputs(study)
        pairs = read_json(study / "checks/input-shape-required-pairs.json")
        (condition,) = plan["conditions"]
        streaming = read_json(campaign / condition["config"])["batching"]
        reference = read_json(campaign / plan["historical_baseline"]["path"])

        self.assertEqual(len(plan["order"]), 3)
        self.assertEqual(
            pairs["comparisons"],
            [["r001-s2048-b15", f"r{rep:03d}-report-stream"] for rep in (1, 2, 3)],
        )
        self.assertEqual(streaming["chunk_width"], 15)
        self.assertEqual(streaming["document_schedule"], "streaming")
        self.assertNotIn("max_inflight_documents", streaming)
        self.assertEqual(len(reference["timings"]), 3)
        comparison = summarize_campaign(campaign)["historical_document_streaming"]
        self.assertFalse(comparison["complete"])

        output = reference["reference_output"]
        runs = [dict(output, run_id=row["run_id"], repetition=row["repetition"])
                for row in plan["order"]]
        report = dict(runs=runs, comparisons=[])
        validation = dict(runs=[dict(run_id=row["run_id"], state="success") for row in runs])
        acceptance = _acceptance_decisions(
            pairs, plan, validation, report, lambda path: read_json(campaign / path)
        )

        self.assertEqual(acceptance["status"], "pass")
        self.assertEqual(acceptance["assessed_comparisons"], 3)
        self.assertEqual(report["historical_reference"]["run_id"], "r001-s2048-b15")

    def test_local_preparation_freezes_every_shape_and_quality_partner_without_ssh(
        self,
    ):
        env_before = self.env_file.read_bytes()
        with (
            patch.object(cli, "project_command") as remote,
            patch.object(cli, "launch_session") as launch,
        ):
            self.assertEqual(self.invoke("prepare", PRESET, "--local-only"), 0)

        remote.assert_not_called()
        launch.assert_not_called()
        self.assertEqual(self.env_file.read_bytes(), env_before)
        profiles = load_catalog(self.root)
        instances = load_instances(self.root, profiles)
        names = set(instances) - set(profiles)
        self.assertEqual(len(names), 1)
        identifier = names.pop()
        profile = instances[identifier]
        self.assertEqual(profile.execution_backend, "gpu_submit")
        self.assertEqual(profile.connection, profiles[PRESET].connection)

        study = self.root / "results/experiments" / identifier
        campaign = study / "input-shape"
        plan = load_campaign(campaign)
        self.assertEqual(len(plan["conditions"]), 11)
        self.assertEqual(len(plan["order"]), 33)
        self.assertEqual(
            Counter(row["repetition"] for row in plan["order"]), {1: 11, 2: 11, 3: 11}
        )
        manifest_bytes = (
            ROOT / "configs/workloads/reduced-500/natural-500.json"
        ).read_bytes()
        shapes = set()
        for condition in plan["conditions"]:
            config = read_json(campaign / condition["config"])
            shapes.add(
                (
                    config["chunking"]["max_source_tokens"],
                    config["batching"]["chunk_width"],
                )
            )
            self.assertEqual(condition["document_count"], 500)
            self.assertEqual(config["execution"]["gpu_workers"], 1)
            self.assertEqual(config["execution"]["partitions"], 12)
            self.assertEqual(config["execution"]["partition_policy"], "token_balanced")
            self.assertEqual(config["generation"]["max_new_tokens"], 1024)
            self.assertEqual(config["merge"]["max_source_tokens"], 31687)
            self.assertEqual(config["spark"]["expected_hosts"], ["ece-nebula20"])
            self.assertTrue(
                config["spark"]["worker_python"].startswith("/home/group6/")
            )
            self.assertTrue(config["cache"]["model_dir"].startswith("/home/group6/"))
            self.assertEqual(
                (campaign / condition["manifest"]).read_bytes(), manifest_bytes
            )

        widths = (1, 2, 4, 8, 12, 15)
        self.assertEqual(
            shapes,
            {(2048, width) for width in widths}
            | {(2048 * width, 1) for width in widths},
        )
        declared = read_json(study / profile.requirements["input-shape"])
        pairs = declared["comparisons"]
        self.assertEqual(len(pairs), 45)
        self.assertEqual(
            {run for pair in pairs for run in pair},
            {run["run_id"] for run in plan["order"]},
        )
        self.assertFalse(
            read_json(study / "preparation.json")["gpu_readiness"]["ready"]
        )
        resolved = resolve_study(
            self.root, profile, {"LOCAL_STUDIES_ROOT": "results/experiments"}
        )
        arguments = cli.controller_arguments(
            self.root, resolved, study_settings(profile, {})
        )
        self.assertEqual(arguments[arguments.index("--server") + 1], "course-group6")
        self.assertEqual(
            arguments[arguments.index("--remote-study") + 1],
            f"/home/group6/spark-llm/runs/{identifier}",
        )
        self.assertNotIn("--ssh-key", arguments)
        self.assertEqual(
            arguments[arguments.index("--execution-backend") + 1], "gpu_submit"
        )
        self.assertNotIn(" resume ", self.output.getvalue())

    def test_incomplete_or_personal_server_bindings_are_rejected(self):
        original = (ROOT / "configs/studies.toml").read_text()
        changes = (
            ('execution_backend = "gpu_submit"', 'execution_backend = "other"'),
            ('execution_backend = "gpu_submit"', "execution_backend = [1]"),
            ('execution_backend = "gpu_submit"\n', ""),
            ('SERVER = "course-group6"', 'SERVER = "course group6"'),
            ('SSH_KEY = ""', 'SSH_KEY = "/personal/key"'),
            ('WORKER_PYTHON = "/home/group6/spark-llm/worker/venv/bin/python"\n', ""),
            (
                'REMOTE_CODE = "/home/group6/spark-llm/tools"',
                'REMOTE_CODE = "relative/tools"',
            ),
        )
        for old, new in changes:
            with self.subTest(change=old), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                (root / "configs").mkdir()
                (root / "configs/studies.toml").write_text(original.replace(old, new))
                with self.assertRaises(ValueError):
                    load_catalog(root)

    def test_7b_candidate_is_frozen_locally_with_its_own_controls_and_partners(self):
        before = self.env_file.read_bytes()
        with patch.object(cli, "project_command") as remote:
            self.assertEqual(
                self.invoke("prepare", "nebula-input-shape-7b", "--local-only"), 0
            )

        remote.assert_not_called()
        self.assertEqual(self.env_file.read_bytes(), before)
        registrations = list((self.root / "results/study-instances").glob("*.json"))
        self.assertEqual(len(registrations), 1)
        record = read_json(registrations[0])
        self.assertEqual(record["preset"], "nebula-input-shape-7b")
        study = self.root / "results/experiments" / record["id"]
        campaign = study / "input-shape"
        plan = load_campaign(campaign)
        self.assertEqual(len(plan["order"]), 33)
        self.assertEqual(len(plan["conditions"]), 11)
        declaration = read_json(study / record["requirements"]["input-shape"])
        self.assertEqual(len(declaration["comparisons"]), 45)
        self.assertEqual(declaration["campaign_id"], plan["campaign_id"])
        declared_runs = {run for pair in declaration["comparisons"] for run in pair}
        self.assertEqual(declared_runs, {run["run_id"] for run in plan["order"]})

        original = read_json(ROOT / "configs/workloads/reduced-500/natural-500.json")
        expected_ids = [row["document_id"] for row in original["documents"]]
        for condition in plan["conditions"]:
            config = read_json(campaign / condition["config"])
            manifest = read_json(campaign / condition["manifest"])
            self.assertEqual(config["model"]["name"], "Qwen/Qwen2.5-7B-Instruct")
            self.assertEqual(config["model"]["weight_format"], "fp16")
            self.assertEqual(config["generation"]["max_new_tokens"], 1024)
            self.assertEqual(config["merge"]["max_source_tokens"], 31687)
            self.assertEqual(
                manifest["metadata"]["tokenizer"]["revision"],
                config["model"]["revision"],
            )
            self.assertEqual(
                [row["document_id"] for row in manifest["documents"]], expected_ids
            )
            self.assertEqual(condition["document_count"], 500)
            self.assertEqual(condition["gpu_workers"], 1)

        self.assertFalse(
            read_json(study / "preparation.json")["gpu_readiness"]["ready"]
        )
        saved_hashes = {
            str(path): file_sha256(path)
            for path in campaign.rglob("*")
            if path.is_file()
        }
        with patch.object(cli, "project_command") as remote:
            self.assertEqual(self.invoke("prepare", PRESET, "--local-only"), 0)

        remote.assert_not_called()
        self.assertTrue(
            all(
                file_sha256(path) == checksum for path, checksum in saved_hashes.items()
            )
        )

    def test_7b_preserves_other_controls_and_rejects_the_1_5b_manifest(self):
        original = load_config(ROOT / "configs/nebula.toml")
        larger = load_config(ROOT / "configs/nebula-7b.toml")
        original["model"].update(
            name=larger["model"]["name"], revision=larger["model"]["revision"]
        )
        self.assertEqual(larger, original)
        specification = (
            ROOT / "configs/experiments/nebula/input-shape-7b.toml"
        ).read_text()
        specification = specification.replace(
            "../../nebula-7b.toml", str(ROOT / "configs/nebula-7b.toml")
        )
        specification = specification.replace(
            "../../workloads/qwen-7b/natural-500.json",
            str(ROOT / "configs/workloads/reduced-500/natural-500.json"),
        )
        specification = specification.replace(
            "../../workloads/qwen-7b/calibration.json",
            str(ROOT / "configs/workloads/qwen-7b/calibration.json"),
        )
        specification = specification.replace(
            'analysis_plan = "analysis.json"',
            f'analysis_plan = "{ROOT / "configs/experiments/nebula/analysis.json"}"',
        )
        path = self.root / "invalid-7b.toml"
        path.write_text(specification)

        with self.assertRaisesRegex(ValueError, "dataset/tokenizer differ"):
            freeze_campaign(path, self.root / "invalid-campaign")

    def test_queue_installation_keeps_the_prepared_model_preset(self):
        from spark_llm_summarization.experiments import nebula

        with patch.object(cli, "project_command") as project:
            self.assertEqual(
                self.invoke("prepare", "nebula-input-shape-7b", "--local-only"), 0
            )

        project.assert_not_called()
        catalog = load_catalog(self.root)
        instances = load_instances(self.root, catalog)
        identifier = next(name for name in instances if name not in catalog)
        profile = instances[identifier]
        settings = study_settings(
            profile, {"LOCAL_STUDIES_ROOT": "results/experiments"}
        )
        archive = (
            self.root / "results/prepared-study-bundles" / (identifier + ".tar.gz")
        )

        with (
            patch.object(nebula, "remote") as remote,
            patch.object(nebula.subprocess, "run"),
        ):
            nebula.project_command(
                self.root, "install", profile, settings, spec=archive
            )

        registration = remote.call_args.kwargs["program"]
        self.assertIn('"preset": "nebula-input-shape-7b"', registration)

    def test_host_operations_use_the_queue_adapter_not_the_ecetesla_launcher(self):
        from spark_llm_summarization.experiments import nebula

        actions = (
            ("connect", PRESET),
            ("deploy", PRESET),
            ("remote-setup", PRESET),
            ("status", PRESET, "--remote"),
            ("collect", PRESET),
        )
        for arguments in actions:
            with (
                self.subTest(arguments=arguments),
                patch.object(cli, "run_local") as remote,
                patch.object(cli, "launch_session") as launch,
                patch.object(nebula, "project_command") as queued,
            ):
                self.assertEqual(self.invoke(*arguments), 0)
                remote.assert_not_called()
                launch.assert_not_called()
                queued.assert_called_once()
                self.assertEqual(queued.call_args.args[3]["SERVER"], "course-group6")

        with patch.object(nebula, "remote") as remote:
            self.assertEqual(self.invoke("smoke", PRESET), 1)
            remote.assert_not_called()

        self.assertIn("queued admission", self.errors.getvalue())

    def test_server_resume_without_admission_never_starts_a_controller(self):
        from spark_llm_summarization.experiments import nebula

        with (
            patch.object(cli, "launch_session") as launch,
            patch.object(nebula, "remote") as remote,
        ):
            self.assertEqual(self.invoke("resume", PRESET, "--on-server"), 1)

        launch.assert_not_called()
        remote.assert_not_called()
        self.assertIn("admission checks are required", self.errors.getvalue())

    def test_nebula_base_changes_only_the_selected_budget_and_merge_limit(self):
        original = load_config(ROOT / "configs/default.toml")
        nebula = load_config(ROOT / "configs/nebula.toml")
        self.assertEqual(nebula["generation"]["max_new_tokens"], 1024)
        self.assertEqual(nebula["merge"]["max_source_tokens"], 31687)
        original["generation"]["max_new_tokens"] = 1024
        original["merge"]["max_source_tokens"] = 31687

        for section in (
            "model",
            "prompts",
            "generation",
            "merge",
            "batching",
            "dataset",
            "startup",
            "chunking",
            "instrumentation",
            "quality",
            "cache",
        ):
            with self.subTest(section=section):
                self.assertEqual(nebula[section], original[section])

        packages = dict(nebula["runtime"]["packages"])
        packages.pop("torch")
        original_packages = dict(original["runtime"]["packages"])
        original_packages.pop("torch")
        self.assertEqual(packages, original_packages)
        self.assertEqual(nebula["runtime"]["cuda"], "12.8")
        self.assertTrue(nebula["runtime"]["packages"]["torch"].endswith("+cu128"))
        self.assertIn("Blackwell", nebula["runtime"]["gpu_name"])


if __name__ == "__main__":
    unittest.main()
