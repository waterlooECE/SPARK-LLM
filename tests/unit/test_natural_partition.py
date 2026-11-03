"""Freeze the fresh workload matrix with complete paired output requirements."""

from collections import Counter
from copy import deepcopy
import csv
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from spark_llm_summarization.artifacts import digest, read_json
from spark_llm_summarization.config import load_config
from spark_llm_summarization.experiments.runner import freeze_campaign, load_campaign
from spark_llm_summarization.experiments.analysis import report_campaign
from spark_llm_summarization.experiments.sensitivity import partition_count_requirements
from spark_llm_summarization.measurement.summary_validation import validate_summaries


ROOT = Path(__file__).resolve().parents[2]


class NaturalPartitionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temporary = tempfile.TemporaryDirectory(prefix="natural partition ")
        root = Path(cls.temporary.name)
        base = root / "base.json"
        base.write_text(json.dumps(load_config(ROOT / "configs/default.toml")))
        example = ROOT / "configs/experiments/natural-partition.example.toml"
        spec = example.read_text().replace(
            'base_config = "../local.toml"',
            "base_config = " + json.dumps(str(base)),
        )
        cls.protocol = ROOT / "configs/experiments/natural-partition-analysis.json"
        spec = spec.replace(
            'analysis_plan = "natural-partition-analysis.json"',
            "analysis_plan = " + json.dumps(str(cls.protocol)),
        )
        for name in ("af01", "af02", "af03", "calibration-source-guard"):
            spec = spec.replace(
                f'"../workloads/af/{name}.json"',
                json.dumps(str(ROOT / f"configs/workloads/af/{name}.json")),
            )
        specification = root / "study.toml"
        specification.write_text(spec)
        cls.campaign = root / "campaign"
        cls.plan = freeze_campaign(specification, cls.campaign)
        cls.specification = specification

    @classmethod
    def tearDownClass(cls):
        cls.temporary.cleanup()

    def read(self, name):
        return read_json(self.campaign / name)

    def test_analysis_plan_retains_exact_bytes_and_detects_tampering(self):
        original = self.protocol.read_bytes()
        reference = self.plan["analysis_plan"]
        expected_path = f"inputs/analysis/{digest(original)}.json"

        self.assertEqual(reference, dict(path=expected_path, sha256=digest(original)))
        self.assertEqual((self.campaign / reference["path"]).read_bytes(), original)
        self.assertEqual(self.plan["files"][reference["path"]], digest(original))
        self.assertEqual(load_campaign(self.campaign), self.plan)

        with tempfile.TemporaryDirectory() as temporary:
            campaign = Path(temporary) / "campaign"
            shutil.copytree(self.campaign, campaign)
            (campaign / reference["path"]).write_bytes(original + b"\n")

            with self.assertRaisesRegex(ValueError, "Frozen source/input changed"):
                load_campaign(campaign)

    def test_analysis_plan_rejects_invalid_core_controls_before_freezing(self):
        valid = read_json(self.protocol)
        invalid = [
            [],
            {**valid, "format_version": True},
            {**valid, "format_version": 2},
            {**valid, "primary_endpoint": "llm_stage_seconds"},
            {**valid, "timing_unit": "stage"},
        ]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            protocol = root / "analysis.json"
            specification = root / "study.toml"
            specification.write_text(
                self.specification.read_text().replace(
                    json.dumps(str(self.protocol)), json.dumps(str(protocol))
                )
            )
            for value in invalid:
                with self.subTest(protocol=value):
                    protocol.write_text(json.dumps(value))
                    with self.assertRaisesRegex(ValueError, "Analysis plan requires"):
                        freeze_campaign(specification, root / "campaign")
                    self.assertFalse((root / "campaign").exists())

    def test_campaign_without_analysis_plan_preserves_existing_behavior(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            specification = root / "study.toml"
            specification.write_text(
                self.specification.read_text().replace(
                    "analysis_plan = " + json.dumps(str(self.protocol)) + "\n", ""
                )
            )
            plan = freeze_campaign(specification, root / "campaign")

            self.assertNotIn("analysis_plan", plan)
            self.assertFalse(
                any(name.startswith("inputs/analysis/") for name in plan["files"])
            )
            self.assertEqual(plan["conditions"], self.plan["conditions"])
            self.assertEqual(plan["order"], self.plan["order"])
            self.assertEqual(load_campaign(root / "campaign"), plan)

    def test_all_54_jobs_have_matched_blocks_and_63_distinct_output_pairs(self):
        plan = self.plan
        requirements = partition_count_requirements(plan, self.read)
        conditions = {condition["id"]: condition for condition in plan["conditions"]}
        planned = {row["run_id"] for row in plan["order"]}

        self.assertEqual(len(conditions), 18)
        self.assertEqual(len(planned), 54)
        self.assertEqual(len(plan["comparisons"]), 6)
        self.assertEqual(len(requirements["comparisons"]), 63)
        for index in range(0, len(plan["order"]), 2):
            before, after = plan["order"][index : index + 2]
            left, right = (conditions[row["condition_id"]] for row in (before, after))
            self.assertEqual(before["repetition"], after["repetition"])
            self.assertEqual(left["pair_key"], right["pair_key"])
            self.assertEqual(
                {left["policy"], right["policy"]},
                {"equal_count", "token_balanced"},
            )

        kinds, covered = Counter(), set()
        for before, after in requirements["comparisons"]:
            self.assertIn(before, planned)
            self.assertIn(after, planned)
            self.assertEqual(before.split("-", 1)[0], after.split("-", 1)[0])
            left, right = (conditions[row.split("-", 1)[1]] for row in (before, after))
            self.assertEqual(left["manifest_sha256"], right["manifest_sha256"])
            if left["policy"] == right["policy"]:
                kinds["same_policy_cross_k"] += 1
                self.assertEqual(left["partitions"], 3)
                self.assertIn(right["partitions"], (12, 48))
            else:
                kinds["same_k_ab"] += 1
                self.assertEqual(left["partitions"], right["partitions"])
            covered.update((before, after))

        self.assertEqual(kinds, {"same_k_ab": 27, "same_policy_cross_k": 36})
        self.assertEqual(covered, planned)
        self.assertEqual(
            len({frozenset(pair) for pair in requirements["comparisons"]}), 63
        )

    def test_one_workload_submatrix_declares_all_21_pairs_without_accepted_results(
        self,
    ):
        plan = deepcopy(self.plan)
        plan["conditions"] = [
            condition
            for condition in plan["conditions"]
            if condition["id"].startswith("af01-")
        ]
        plan["comparisons"] = [
            group for group in plan["comparisons"] if group["id"].startswith("af01-")
        ]
        plan["order"] = [
            row for row in plan["order"] if row["condition_id"].startswith("af01-")
        ]

        requirements = partition_count_requirements(plan, self.read)

        self.assertEqual(len(plan["order"]), 18)
        self.assertEqual(len(requirements["comparisons"]), 21)
        self.assertFalse((self.campaign / "attempts").exists())

    def test_all_missing_partners_fail_acceptance_instead_of_passing_silently(self):
        requirements = partition_count_requirements(self.plan, self.read)
        root = Path(self.temporary.name)
        path = root / "missing-pairs.json"
        path.write_text(json.dumps(requirements))

        report = validate_summaries(
            self.campaign, root / "missing-quality", requirements=path
        )

        self.assertEqual(report["acceptance"]["required_comparisons"], 63)
        self.assertEqual(report["acceptance"]["assessed_comparisons"], 0)
        self.assertEqual(report["acceptance"]["status"], "fail")

    def test_pending_export_keeps_protocol_bytes_and_all_27_planned_policy_pairs(self):
        from spark_llm_summarization.experiments.bundles import result_file_signatures
        from spark_llm_summarization.experiments.exports import export_campaign

        before = result_file_signatures(self.campaign)
        output = Path(self.temporary.name) / "pending-export"

        provenance = export_campaign(self.campaign, output)

        self.assertFalse(provenance["complete"])
        self.assertEqual(result_file_signatures(self.campaign), before)
        self.assertEqual(
            (output / "analysis-plan.json").read_bytes(), self.protocol.read_bytes()
        )
        self.assertEqual(provenance["analysis_plan"], self.plan["analysis_plan"])
        self.assertIn("analysis-plan.json", provenance["output_files"])
        with (output / "tables/policy-pairs.csv").open() as stream:
            pairs = list(csv.DictReader(stream))

        self.assertEqual(len(pairs), 27)
        for pair in pairs:
            self.assertEqual(pair["available"], "False")
            self.assertEqual(pair["equal_count_state"], "pending")
            self.assertEqual(pair["token_balanced_state"], "pending")
            self.assertEqual(pair["log_time_ratio"], "")
            self.assertEqual(pair["seconds_saved"], "")

        points = read_json(output / "plot-data.json")["comparisons"]
        log_points = [point for point in points if point["metric"] == "log_time_ratio"]
        self.assertEqual(len(log_points), 9)
        self.assertEqual({point["partitions"] for point in log_points}, {3, 12, 48})
        self.assertTrue(all(point["statistics"]["n"] == 0 for point in log_points))

    def test_offline_report_loads_batched_k_histograms_and_start_time_gaps(self):
        selected = set(self.plan["comparisons"][0]["conditions"])
        completed = [
            run
            for run in self.plan["order"]
            if run["condition_id"] in selected and run["repetition"] == 1
        ]
        with tempfile.TemporaryDirectory() as temporary:
            campaign = Path(temporary) / "campaign"
            shutil.copytree(self.campaign, campaign)
            for index, run in enumerate(completed):
                attempt = campaign / "attempts" / run["run_id"] / "attempt-0001"
                (attempt / "result").mkdir(parents=True)
                artifacts = {
                    "status.json": dict(success=True),
                    "result/plans.json": {"fixed": "graph"},
                    "result/accepted.json": dict(summaries={"report": str(index)}),
                    "result/quality.json": dict(
                        mean=dict(fmeasure=0.5), human_review_status="pending"
                    ),
                    "result/timing.json": dict(
                        start_wall_time_ns=10**18 + index * 200 * 10**9
                    ),
                }
                for name, value in artifacts.items():
                    (attempt / name).write_text(json.dumps(value))

            metrics = dict(
                complete_job_seconds=100,
                allocated_gpus=3,
                documents_per_second=10,
                source_tokens_per_second=100,
                documents_per_allocated_gpu_hour=12000,
                llm_stage_seconds=60,
                work=dict(chunk_calls=4, merge_calls=1, generated_tokens=100),
                work_by_stage={
                    "chunk": dict(
                        generated_tokens=80,
                        input_tokens=100,
                        padding_tokens=25,
                        eos_inactive_slots=20,
                        gpu_execution_seconds=8,
                    ),
                    "merge": dict(generated_tokens=20),
                },
                workers={
                    "worker": dict(
                        end_of_job_drain_seconds=0,
                        sampled_device_memory_peak_bytes=300,
                        pytorch_peak_allocated_bytes=200,
                        pytorch_peak_reserved_bytes=250,
                    )
                },
                driver_phases={},
                document_partition_tasks=dict(max_to_median=1.2),
                realized_batch_widths={"1": 1, "2": 2},
            )
            with patch(
                "spark_llm_summarization.experiments.analysis.validate_attempt",
                return_value=metrics,
            ):
                report = report_campaign(campaign)

        group = report["partition_count_sensitivity"][0]
        self.assertEqual(group["completed_repetitions"], 1)
        self.assertFalse(group["complete"])
        self.assertEqual(group["fixed_chunk_width"], 4)
        matched = group["repetitions"][0]
        self.assertIn("cross_k_start_gap_seconds", matched)
        self.assertTrue(
            all(cell["chunk_batch_histogram"] == {"2": 2} for cell in matched["cells"])
        )
        for cell in matched["cells"]:
            context = cell["work_aware_performance"]
            self.assertEqual(context["source_tokens_per_second"], 100)
            self.assertEqual(context["chunk_generated_tokens"], 80)
            self.assertEqual(context["mean_chunk_batch_width"], 2)
            self.assertEqual(context["full_chunk_batch_percent"], 0)
            self.assertEqual(context["padding_input_slot_percent"], 20)
            self.assertEqual(context["generated_tokens_per_second"], 1)
            self.assertEqual(context["chunk_generated_tokens_per_generation_second"], 10)

    def test_requirements_command_preserves_frozen_inputs_and_refuses_overwrite(self):
        output = Path(self.temporary.name) / "required-pairs.json"
        command = [
            sys.executable,
            str(ROOT / "scripts/declare_partition_pairs.py"),
            "--campaign",
            str(self.campaign),
            "--output",
            str(output),
        ]
        before = (self.campaign / "plan.json").read_bytes()

        result = subprocess.run(command, capture_output=True, text=True)

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("63", result.stdout)
        self.assertEqual(len(read_json(output)["comparisons"]), 63)
        self.assertEqual((self.campaign / "plan.json").read_bytes(), before)
        self.assertNotEqual(subprocess.run(command, capture_output=True).returncode, 0)
