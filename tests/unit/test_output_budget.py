"""Keep output-budget pilots disjoint, matched and separate from benchmarks."""

from copy import deepcopy
from dataclasses import replace
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from spark_llm_summarization.artifacts import file_sha256
from spark_llm_summarization.config import load_config
from spark_llm_summarization.experiments import output_budget
from spark_llm_summarization.experiments.bundles import create_bundle
from spark_llm_summarization.experiments.capacity import validate_capacity_widths
from spark_llm_summarization.experiments.catalog import load_catalog
from spark_llm_summarization.experiments.output_budget import (
    collect_output_budget,
    prepare_output_budget,
)
from spark_llm_summarization.experiments.runner import load_campaign

ROOT = Path(__file__).resolve().parents[2]
RECIPE = ROOT / "configs/experiments/nebula/output-budget.json"


class OutputBudgetTests(unittest.TestCase):
    def test_32b_screen_contains_only_three_disjoint_calibration_pilots(self):
        recipe = ROOT / "configs/experiments/nebula/qwen-32b-calibration.json"
        controls = [
            ROOT / "configs/studies.toml",
            ROOT / "configs/nebula.toml",
            ROOT / "configs/nebula-7b.toml",
            RECIPE,
        ]
        before = {path: file_sha256(path) for path in controls}
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "screen"
            report = prepare_output_budget(recipe, output)

            self.assertEqual(report["expected_pilots"], 3)
            self.assertEqual(report["reports_per_pilot"], 24)
            self.assertEqual(len(report["groups"]), 1)
            self.assertEqual(report["groups"][0]["id"], "qwen-32b-o1024")
            campaign = output / "groups/qwen-32b-o1024"
            plan = load_campaign(campaign)
            self.assertEqual(plan["purpose"], "calibration")
            self.assertEqual(len(plan["order"]), 3)
            self.assertEqual(
                {row["id"] for row in plan["conditions"]},
                {"s2048-b1", "s2048-b15", "s30720-b1"},
            )
            for condition in plan["conditions"]:
                config = json.loads((campaign / condition["config"]).read_text())
                self.assertEqual(condition["document_count"], 24)
                self.assertEqual(config["model"]["name"], "Qwen/Qwen2.5-32B-Instruct")
                self.assertEqual(config["generation"]["max_new_tokens"], 1024)
                self.assertTrue(config["generation"]["stop_at_eos"])
                self.assertEqual(config["merge"]["max_source_tokens"], 31687)

        self.assertEqual({path: file_sha256(path) for path in controls}, before)

    def test_32b_inputs_preserve_the_fixed_selections_with_a_new_model_identity(self):
        directory = ROOT / "configs/workloads/qwen-32b"
        report = json.loads((directory / "preparation.json").read_text())
        for name, parent in (
            ("natural-500.json", "reduced-500/natural-500.json"),
            ("calibration.json", "af/calibration-source-guard.json"),
        ):
            original = json.loads((ROOT / "configs/workloads" / parent).read_text())
            manifest = json.loads((directory / name).read_text())
            fields = ("document_id", "text_sha256", "reference_sha256")
            self.assertEqual(
                [[row[field] for field in fields] for row in manifest["documents"]],
                [[row[field] for field in fields] for row in original["documents"]],
            )
            self.assertEqual(
                manifest["metadata"]["tokenizer"]["name"],
                "Qwen/Qwen2.5-32B-Instruct",
            )
            self.assertEqual(file_sha256(directory / name), report["files"][name])

        self.assertEqual(
            report["model"]["revision"], "5ede1c97bbab6ce5cda5812749b4c0bdf79b18dd"
        )
        self.assertFalse(report["gpu_readiness"])
        self.assertEqual(report["request_budgets"]["2048"]["merge_fan_in"], 30)

        smaller = load_config(ROOT / "configs/nebula-7b.toml")
        larger = load_config(ROOT / "configs/nebula-32b.toml")
        smaller["model"].update(
            name=larger["model"]["name"], revision=larger["model"]["revision"]
        )
        self.assertEqual(larger, smaller)

    def test_1024_followup_freezes_six_pilots_without_changing_the_original_recipe(
        self,
    ):
        recipe = ROOT / "configs/experiments/nebula/output-budget-1024.json"
        original_hash = file_sha256(RECIPE)
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "screen"
            report = prepare_output_budget(recipe, output)

            self.assertEqual(report["expected_pilots"], 6)
            self.assertEqual(len(report["groups"]), 2)
            for group in report["groups"]:
                campaign = output / "groups" / group["id"]
                plan = load_campaign(campaign)
                self.assertEqual(len(plan["order"]), 3)
                for condition in plan["conditions"]:
                    config = json.loads((campaign / condition["config"]).read_text())
                    self.assertEqual(condition["document_count"], 24)
                    self.assertEqual(config["generation"]["max_new_tokens"], 1024)
                    self.assertEqual(config["merge"]["max_source_tokens"], 31687)
                    self.assertLessEqual(
                        config["merge"]["max_source_tokens"] + 57 + 1024,
                        config["model"]["context_window"],
                    )

            with (
                patch.object(output_budget, "_check_runtime_paths"),
                patch.object(
                    output_budget,
                    "run_queued_check",
                    side_effect=RuntimeError("Fixture stop before GPU work"),
                ),
            ):
                with self.assertRaisesRegex(RuntimeError, "Fixture stop"):
                    output_budget.run_output_budget(output)

            status = json.loads((output / "status.json").read_text())
            self.assertEqual(status["target"], 6)

        self.assertEqual(file_sha256(RECIPE), original_hash)

    def test_1024_recipe_must_declare_a_merge_source_limit(self):
        definition = json.loads(RECIPE.read_text())
        definition["budgets"] = [1024]
        del definition["merge_source_tokens"]

        with tempfile.TemporaryDirectory() as temporary:
            recipe = Path(temporary) / "recipe.json"
            recipe.write_text(json.dumps(definition))
            output = Path(temporary) / "screen"

            with self.assertRaisesRegex(ValueError, "explicit merge source limit"):
                prepare_output_budget(recipe, output)

            self.assertFalse(output.exists())

    def test_twelve_pilots_change_only_model_identity_budget_and_declared_shape(self):
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "screen"
            report = prepare_output_budget(RECIPE, output)
            self.assertEqual(report["expected_pilots"], 12)
            self.assertEqual(len(report["groups"]), 4)
            deployment = load_catalog(ROOT)["nebula-input-shape"].connection
            controls = []
            for group in report["groups"]:
                campaign = output / "groups" / group["id"]
                plan = load_campaign(campaign)
                self.assertEqual(plan["purpose"], "calibration")
                self.assertEqual(len(plan["order"]), 3)
                for condition in plan["conditions"]:
                    config = json.loads((campaign / condition["config"]).read_text())
                    self.assertEqual(condition["document_count"], 24)
                    self.assertEqual(
                        config["generation"]["max_new_tokens"], group["budget"]
                    )
                    self.assertEqual(config["merge"]["max_source_tokens"], 32000)
                    self.assertEqual(
                        config["spark"]["worker_python"], deployment["WORKER_PYTHON"]
                    )
                    self.assertEqual(
                        config["cache"]["model_dir"], deployment["MODEL_CACHE"]
                    )
                    fixed = deepcopy(config)
                    del fixed["model"]["name"], fixed["model"]["revision"]
                    del fixed["generation"]["max_new_tokens"]
                    del fixed["chunking"]["max_source_tokens"]
                    del fixed["batching"]["chunk_width"]
                    controls.append(fixed)

            self.assertTrue(all(config == controls[0] for config in controls))
            with self.assertRaises(FileExistsError):
                prepare_output_budget(RECIPE, output)

    def test_unresolved_deployment_is_rejected_before_freezing(self):
        profile = load_catalog(ROOT)["nebula-input-shape"]
        unresolved = replace(
            profile,
            connection=dict(profile.connection, WORKER_PYTHON="/absolute/path/python"),
        )
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "screen"
            with patch.object(
                output_budget, "load_catalog", return_value={profile.id: unresolved}
            ):
                with self.assertRaisesRegex(ValueError, "WORKER_PYTHON"):
                    prepare_output_budget(RECIPE, output)

            self.assertFalse(output.exists())

    def test_missing_runtime_path_stops_before_queue_submission(self):
        with tempfile.TemporaryDirectory() as temporary:
            study = Path(temporary) / "screen"
            prepare_output_budget(RECIPE, study)

            with (
                patch.object(output_budget.os, "access", return_value=False),
                patch.object(output_budget, "run_queued_check") as submit,
            ):
                with self.assertRaisesRegex(ValueError, "worker Python executable"):
                    output_budget.run_output_budget(study)

            submit.assert_not_called()
            status = json.loads((study / "status.json").read_text())
            self.assertEqual(status["state"], "failed")
            self.assertEqual(status["completed_pilots"], 0)

    def test_collection_restores_campaign_layout_and_reuses_verified_archives(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "completed-attempt"
            source.mkdir()
            (source / "measurement.json").write_text('{"success":true}\n')
            archive = root / "result.tar.gz"
            create_bundle(source, archive)
            destination = root / "local-study"
            member = "groups/model/attempts/run/attempt-0001"
            status = dict(
                state="complete",
                archives=[
                    dict(
                        name=archive.name,
                        sha256=file_sha256(archive),
                        source=member,
                    )
                ],
            )
            transfers = []
            commands = []
            key = root / "fixture-identity"
            key.write_text("fixture")

            def execute(command, **kwargs):
                commands.append(command)
                if command[0] == "ssh":
                    return subprocess.CompletedProcess(
                        command, 0, json.dumps(status), ""
                    )

                remote = (
                    archive
                    if not command[-2].endswith(".sha256")
                    else Path(str(archive) + ".sha256")
                )
                shutil.copyfile(remote, command[-1])
                transfers.append(command[-1])
                return subprocess.CompletedProcess(command, 0)

            with patch(
                "spark_llm_summarization.experiments.output_budget.subprocess.run",
                side_effect=execute,
            ):
                collect_output_budget(
                    "fixture", "/remote/study", destination, False, ssh_key=key
                )
                collect_output_budget("fixture", "/remote/study", destination, False)

            self.assertEqual(len(transfers), 2)
            for command in commands[:3]:
                self.assertEqual(command[command.index("-i") + 1], str(key.resolve()))
            self.assertNotIn("-i", commands[3])
            self.assertEqual(
                (destination / member / "measurement.json").read_bytes(),
                (source / "measurement.json").read_bytes(),
            )

    def test_first_capacity_request_is_valid_and_a_failure_stops_before_pilots(self):
        with tempfile.TemporaryDirectory() as temporary:
            study = Path(temporary) / "screen"
            prepare_output_budget(RECIPE, study)

            def stop_after_checking_arguments(command, *, source, directory):
                start = command.index("--widths") + 1
                end = command.index("--output")
                widths = [int(value) for value in command[start:end]]
                validate_capacity_widths(widths)
                self.assertIn(15, widths)
                raise RuntimeError("Fixture capacity failure")

            with (
                patch.object(output_budget, "_check_runtime_paths"),
                patch.object(
                    output_budget,
                    "run_queued_check",
                    side_effect=stop_after_checking_arguments,
                ),
                patch.object(output_budget, "run_campaign") as run,
            ):
                with self.assertRaisesRegex(RuntimeError, "Fixture capacity failure"):
                    output_budget.run_output_budget(study)

            run.assert_not_called()
            status = json.loads((study / "status.json").read_text())
            self.assertEqual(status["state"], "failed")
            self.assertEqual(status["completed_pilots"], 0)
            self.assertEqual(status["archives"], [])
