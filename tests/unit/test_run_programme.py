"""One physical run can support several declared experiment comparisons."""

from collections import Counter
from copy import deepcopy
import csv
import json
import os
import shutil
import subprocess
import sys
import tomllib
import unittest

from spark_llm_summarization.artifacts import json_bytes, read_json
from spark_llm_summarization.experiments.analysis import summarize_campaign
from spark_llm_summarization.experiments.catalog import ResolvedStudy, StudyProfile
from spark_llm_summarization.experiments.export_data import collect_export_data
from spark_llm_summarization.experiments.exports import write_tables
from spark_llm_summarization.experiments.preparation import (
    _write_spec,
    prepare_study,
    preparation_inputs,
    register_instance,
    load_instances,
)
from spark_llm_summarization.experiments.required_comparisons import (
    required_comparisons,
)
from spark_llm_summarization.experiments.run_programme import (
    compile_programme,
    validate_programme,
)
from tests.fixtures.campaigns import ROOT
from tests.fixtures.run_programme import RunProgrammeFixture


class RunProgrammeTests(RunProgrammeFixture, unittest.TestCase):
    def test_shared_schedule_executes_one_attempt_per_unique_condition_and_repetition(
        self,
    ):
        self.programme()
        plan = self.prepare_programme()
        campaign = self.root / "shared"
        self.assertEqual(len(plan["conditions"]), 3)
        self.assertEqual(len(plan["order"]), 9)
        self.assertEqual(self.execute(campaign, executor=self.successful_executor), 9)
        self.assertEqual(self.execute(campaign, executor=self.successful_executor), 0)

        report = summarize_campaign(campaign)
        self.assertTrue(report["complete"])
        self.assertEqual(report["run_reuse"]["reused_runs"], 3)
        self.assertEqual(len(report["runs"]), 9)
        self.assertEqual(len(report["attempts"]), 9)
        self.assertEqual(len(self.calls), 9)
        experiments = report["experiments"]
        shared = set(experiments[0]["run_ids"]) & set(experiments[1]["run_ids"])
        self.assertEqual(len(shared), 3)
        self.assertEqual(shared, set(experiments[0]["shared_run_ids"]))
        self.assertTrue(all(row["completed_runs"] == 6 for row in experiments))
        self.assertEqual(
            Counter(row["repetition"] for row in report["runs"]), {1: 3, 2: 3, 3: 3}
        )

        declarations = required_comparisons(
            plan, lambda name: read_json(campaign / name)
        )
        self.assertEqual(len(declarations["comparisons"]), 6)
        values = {row["run_id"]: row for row in report["runs"]}
        for baseline, candidate in declarations["comparisons"]:
            self.assertEqual(
                values[baseline]["repetition"], values[candidate]["repetition"]
            )

    def test_shared_run_exports_reference_one_measurement_table(self):
        self.programme()
        self.prepare_programme()
        campaign = self.root / "shared"
        self.execute(campaign, executor=self.successful_executor)
        report, data = collect_export_data(campaign)
        output = self.root / "tables"
        write_tables(data, report, output)
        with (output / "runs.csv").open() as stream:
            runs = list(csv.DictReader(stream))
        with (output / "experiment-runs.csv").open() as stream:
            references = list(csv.DictReader(stream))

        self.assertEqual(len(runs), 9)
        self.assertEqual(len(references), 12)
        self.assertEqual(
            {row["run_id"] for row in references}, {row["run_id"] for row in runs}
        )
        self.assertNotIn("complete_job_seconds", references[0])

    def test_failed_shared_control_blocks_both_experiments_and_is_retried_once(self):
        self.programme()
        self.prepare_programme()
        campaign = self.root / "shared"

        def fail_shared_control(command, **options):
            config = read_json(command[command.index("--config") + 1])
            if (
                config["execution"]["partition_policy"] == "token_balanced"
                and config["execution"]["gpu_workers"] == 1
            ):
                return 7
            return self.successful_executor(command, **options)

        self.execute(campaign, executor=fail_shared_control)
        report = summarize_campaign(campaign)
        for experiment in report["experiments"]:
            self.assertEqual(experiment["states"]["failed"], 1)

        self.execute(campaign, executor=self.successful_executor, retry_incomplete=True)
        retried = summarize_campaign(campaign)
        self.assertTrue(retried["complete"])
        self.assertEqual(len(retried["runs"]), 9)
        self.assertEqual(len(retried["attempts"]), 10)
        self.assertEqual(retried["attempt_states"], dict(failed=1, success=9))

    def test_changed_controls_or_manifest_bytes_are_not_merged(self):
        for field in ("chunk_width", "manifest", "partitions"):
            with self.subTest(field=field):
                source = self.programme()
                path = self.root / "scaling.toml"
                specification = tomllib.loads(path.read_text())
                baseline = specification["conditions"][0]
                if field == "manifest":
                    alternative = read_json(self.evaluation)
                    alternative["selection"]["seed"] = 94321
                    manifest = self.root / "alternate.json"
                    manifest.write_bytes(json_bytes(alternative))
                    baseline[field] = str(manifest)
                else:
                    baseline[field] = 2
                _write_spec(path, specification)
                compiled, record = compile_programme(source)
                self.assertEqual(len(compiled["conditions"]), 4)
                self.assertEqual(record["reused_runs"], 0)

                for name in ("policies", "scaling"):
                    shutil.rmtree(self.root / name)

    def test_missing_experiment_coverage_and_unknown_references_are_rejected(self):
        source = self.programme()
        original = tomllib.loads(source.read_text())
        variants = [
            [original["experiments"][0]],
            [
                original["experiments"][0],
                dict(original["experiments"][1], conditions=["missing"]),
            ],
            [original["experiments"][0], dict(original["experiments"][1], number=1)],
        ]
        for experiments in variants:
            with self.subTest(experiments=experiments):
                _write_spec(source, dict(original, experiments=experiments))
                with self.assertRaises(ValueError):
                    compile_programme(source)

    def test_wrong_source_to_run_binding_is_rejected_before_execution(self):
        self.programme()
        plan = self.prepare_programme()
        campaign = self.root / "shared"
        record = read_json(campaign / plan["run_programme"]["path"])
        changed = deepcopy(record)
        changed["bindings"][0]["condition_id"] = changed["bindings"][1]["condition_id"]
        with self.assertRaisesRegex(ValueError, "changes its source configuration"):
            validate_programme(
                changed,
                plan["conditions"],
                plan["comparisons"],
                lambda name: read_json(campaign / name),
                repetitions=3,
                seed=plan["run_order_seed"],
            )

    def test_experiments_cannot_borrow_undeclared_comparison_partners(self):
        source = self.programme()
        policies = self.root / "policies.toml"
        specification = tomllib.loads(policies.read_text())
        specification["conditions"] = specification["conditions"][:1]
        _write_spec(policies, specification)
        programme = tomllib.loads(source.read_text())
        programme["experiments"][0]["conditions"] = ["a"]
        _write_spec(source, programme)
        plan = self.prepare_programme()

        with self.assertRaisesRegex(ValueError, "Every frozen condition needs"):
            required_comparisons(
                plan, lambda name: read_json(self.root / "shared" / name)
            )

        changed = deepcopy(plan)
        changed["conditions"] = changed["conditions"][:-1]
        with self.assertRaisesRegex(ValueError, "cover exactly the scheduled"):
            required_comparisons(
                changed, lambda name: read_json(self.root / "shared" / name)
            )

    def test_source_controls_and_repetition_counts_cannot_change_silently(self):
        source = self.programme()
        path = self.root / "scaling.toml"
        original = tomllib.loads(path.read_text())
        for changes in (
            dict(repetitions=4),
            dict(exclusion_rules={"different": "different rule"}),
        ):
            with self.subTest(changes=changes):
                _write_spec(path, dict(original, **changes))
                with self.assertRaises(ValueError):
                    compile_programme(source)

    def test_preparation_and_preview_use_the_existing_study_interface(self):
        self.programme()
        profile = StudyProfile(
            id="shared-test",
            description="Shared fixture runs",
            directory="shared-test",
            local_directory="shared-test",
            campaigns=("shared",),
            prepare_enabled=True,
            preparation_specs={"shared": "programme.toml"},
        )
        resolved = ResolvedStudy(
            profile, self.root / "studies/shared-test", "/server/shared-test", None
        )
        instance, archive = prepare_study(
            self.root,
            resolved,
            {"WORKER_PYTHON": self.config["spark"]["worker_python"], "MODEL_CACHE": ""},
        )
        register_instance(self.root, "shared-test", instance.id, instance.requirements)
        self.assertIn(instance.id, load_instances(self.root, {"shared-test": profile}))
        prepared = self.root / "studies" / instance.id
        output = subprocess.run(
            [
                sys.executable,
                str(ROOT / "scripts/run_study.py"),
                "--local-study",
                str(prepared),
                "--remote-study",
                "/unused",
                "--server",
                "unused",
                "--remote-python",
                "unused",
                "--campaigns",
                "shared",
                "--preview",
            ],
            env=dict(os.environ, PYTHONPATH=str(ROOT / "src")),
            text=True,
            capture_output=True,
            check=True,
        )
        stages = json.loads(output.stdout)
        self.assertEqual(stages[0]["target"], 9)
        self.assertEqual(stages[0]["run_reuse"]["reused_runs"], 3)
        self.assertEqual([row["number"] for row in stages[0]["experiments"]], [1, 2])
        self.assertTrue(archive.exists())

    def test_readiness_lists_all_source_specification_dependencies(self):
        self.programme()
        profile = StudyProfile(
            id="fixture",
            description="fixture",
            directory="fixture",
            local_directory="fixture",
            campaigns=("shared",),
            preparation_specs={"shared": "programme.toml"},
        )
        inputs = set(preparation_inputs(self.root, profile))
        for path in (
            self.root / "programme.toml",
            self.root / "policies.toml",
            self.root / "scaling.toml",
            self.base,
            self.evaluation,
            self.calibration,
            self.root / "analysis.json",
        ):
            self.assertIn(path.resolve(), inputs)

    def test_actual_programme_retains_every_planned_comparison(self):
        source = ROOT / "configs/experiments/large/run-programme.toml"
        plan = self.prepare_programme(source)
        campaign = self.root / "shared"
        report = summarize_campaign(campaign)
        declarations = required_comparisons(
            plan, lambda name: read_json(campaign / name)
        )

        self.assertEqual(len(plan["conditions"]), 40)
        self.assertEqual(len(plan["order"]), 120)
        self.assertEqual(
            {condition["document_count"] for condition in plan["conditions"]},
            {500, 1000, 1500},
        )
        self.assertEqual(len(declarations["comparisons"]), 126)
        self.assertEqual(
            [row["number"] for row in report["experiments"]], list(range(1, 9))
        )
        self.assertEqual(report["run_reuse"]["reused_runs"], 9)
        self.assertEqual(report["run_states"], {"pending": 120})
        natural = [
            row
            for row in plan["conditions"]
            if row["id"].startswith("principal-natural-")
        ]
        self.assertEqual(len(natural), 4)
        self.assertFalse(
            any(row["id"].startswith("input-shape-") for row in plan["conditions"])
        )
        self.assertEqual(
            Counter(row["kind"] for row in plan["comparisons"]),
            {
                "batching_interaction": 3,
                "partition_count": 1,
                "execution_policy": 1,
                "workload_size": 1,
                "weak_scaling": 1,
            },
        )


if __name__ == "__main__":
    unittest.main()
