from copy import deepcopy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from spark_llm_summarization.config import load_config
from spark_llm_summarization.experiments.analysis import report_campaign
from spark_llm_summarization.experiments.comparisons import validate_comparisons
from spark_llm_summarization.experiments.runner import freeze_campaign
from spark_llm_summarization.experiments.sensitivity import (
    chunk_batch_evidence,
    sensitivity_reports,
)
from tests.fixtures.cost_models import source_manifest


ROOT = Path(__file__).resolve().parents[2]


class SensitivityTests(unittest.TestCase):
    def group(self, kind):
        base = load_config(ROOT / "configs/default.toml")
        storage, conditions, rows = {}, [], []
        levels = (1, 2) if kind == "batching_interaction" else (3, 12)
        durations = (
            (100, 90, 70, 50) if kind == "batching_interaction" else (120, 80, 90, 75)
        )

        for level in levels:
            for policy in ("equal_count", "token_balanced"):
                identifier = f"{policy}-{level}"
                config = deepcopy(base)
                config["execution"]["partition_policy"] = policy

                if kind == "batching_interaction":
                    config["batching"]["chunk_width"] = level
                else:
                    config["execution"]["partitions"] = level

                storage[identifier] = config
                conditions.append(
                    dict(
                        id=identifier,
                        policy=policy,
                        manifest_sha256="same-manifest",
                        config=identifier,
                        gpu_workers=3,
                        partitions=config["execution"]["partitions"],
                    )
                )
                width = config["batching"]["chunk_width"]
                histogram = {"1": 5} if width == 1 else {"1": 1, "2": 2}
                rows.append(
                    dict(
                        condition_id=identifier,
                        run_id=identifier,
                        policy=policy,
                        repetition=1,
                        state="success",
                        plan_sha256="same-graph",
                        complete_job_seconds=durations[len(rows)],
                        work=dict(
                            chunk_calls=4,
                            merge_calls=1,
                            generated_tokens=20 + len(rows),
                            padding_tokens=2,
                        ),
                        rouge_l_f1=0.4 + len(rows) / 100,
                        task_max_to_median=1.5,
                        realized_batch_widths=histogram,
                        output_hashes={"report": str(width)},
                    )
                )

        group = dict(
            id="example",
            kind=kind,
            conditions=[condition["id"] for condition in conditions],
        )
        plan = dict(conditions=conditions, comparisons=[group], repetitions=1)

        return storage, plan, rows

    def test_batching_difference_of_differences_retains_work_quality_and_actual_batches(
        self,
    ):
        storage, plan, rows = self.group("batching_interaction")
        validate_comparisons(
            plan["comparisons"], plan["conditions"], storage.__getitem__
        )
        report = sensitivity_reports(plan, rows, storage.__getitem__)[
            "batching_interaction"
        ][0]

        self.assertTrue(report["complete"])
        self.assertEqual(report["change_in_policy_benefit_seconds"]["median"], 10)
        repetition = report["repetitions"][0]

        self.assertEqual(repetition["policy_benefit_base_seconds"], 10)
        self.assertEqual(repetition["policy_benefit_treatment_seconds"], 20)
        self.assertFalse(repetition["output_hashes_equal"])
        cells = repetition["cells"]

        self.assertEqual(cells[0]["chunk_batch_histogram"], {"1": 4})
        self.assertEqual(cells[2]["chunk_batch_histogram"], {"2": 2})
        self.assertEqual(cells[2]["achieved_max_chunk_width"], 2)
        self.assertNotEqual(
            cells[0]["work"]["generated_tokens"], cells[2]["work"]["generated_tokens"]
        )
        self.assertNotEqual(cells[0]["rouge_l_f1"], cells[2]["rouge_l_f1"])

    def test_partition_count_reports_policy_specific_gains_without_double_subtracting_overhead(
        self,
    ):
        storage, plan, rows = self.group("partition_count")
        validate_comparisons(
            plan["comparisons"], plan["conditions"], storage.__getitem__
        )
        report = sensitivity_reports(plan, rows, storage.__getitem__)[
            "partition_count"
        ][0]

        self.assertEqual(report["treatment_levels"], [3, 12])
        self.assertEqual(
            report["seconds_saved_by_more_partitions"]["equal_count"]["median"], 30
        )
        self.assertEqual(
            report["seconds_saved_by_more_partitions"]["token_balanced"]["median"], 5
        )
        self.assertEqual(report["change_in_policy_benefit_seconds"]["median"], -25)

    def test_missing_failed_and_duplicate_cells_cannot_supply_an_interaction(self):
        storage, plan, rows = self.group("batching_interaction")

        for incomplete in (rows[:-1], [*rows[:-1], {**rows[-1], "state": "invalid"}]):
            report = sensitivity_reports(plan, incomplete, storage.__getitem__)[
                "batching_interaction"
            ][0]

            self.assertFalse(report["complete"])
            self.assertEqual(report["repetitions"], [])
            self.assertEqual(report["change_in_policy_benefit_seconds"]["n"], 0)
            self.assertEqual(
                report["incomplete_repetitions"][0]["unavailable_conditions"],
                [rows[-1]["condition_id"]],
            )

        with self.assertRaisesRegex(ValueError, "Duplicate"):
            sensitivity_reports(plan, [*rows, rows[0]], storage.__getitem__)

        changed = deepcopy(rows)
        changed[-1]["plan_sha256"] = "changed-graph"

        with self.assertRaisesRegex(ValueError, "graph"):
            sensitivity_reports(plan, changed, storage.__getitem__)

    def test_invalid_controls_manifests_and_treatment_levels_are_rejected(self):
        for kind in ("batching_interaction", "partition_count"):
            for corruption in (
                "controls",
                "manifest",
                "duplicate_cell",
                "missing",
                "wrong_level",
            ):
                storage, plan, _ = self.group(kind)
                condition = plan["conditions"][-1]
                config = storage[condition["config"]]

                if corruption == "controls":
                    config["startup"]["mode"] = "cold"
                elif corruption == "manifest":
                    condition["manifest_sha256"] = "different"
                elif corruption == "duplicate_cell":
                    condition["policy"] = "equal_count"
                    config["execution"]["partition_policy"] = "equal_count"
                elif corruption == "missing":
                    plan["comparisons"][0]["conditions"].pop()
                elif kind == "batching_interaction":
                    config["batching"]["chunk_width"] = 3
                else:
                    config["execution"]["partitions"] = 6
                    condition["partitions"] = 6

                with (
                    self.subTest(kind=kind, corruption=corruption),
                    self.assertRaises(ValueError),
                ):
                    validate_comparisons(
                        plan["comparisons"], plan["conditions"], storage.__getitem__
                    )

    def test_underfilled_batches_are_reported_without_claiming_the_requested_width(
        self,
    ):
        _, _, rows = self.group("batching_interaction")
        evidence = chunk_batch_evidence(rows[0], requested_width=2)

        self.assertEqual(evidence["achieved_max_chunk_width"], 1)
        self.assertEqual(evidence["full_chunk_batches"], 0)
        self.assertEqual(evidence["partial_chunk_batches"], 4)
        for histogram in ({"1": 0, "2": 2}, {"1": 1, "2": 3}, {"1": 1, "4": 1}):
            with self.assertRaises(ValueError):
                chunk_batch_evidence(
                    {**rows[0], "realized_batch_widths": histogram}, requested_width=2
                )

    def test_freeze_and_offline_report_integrate_typed_groups(self):
        storage, _, synthetic = self.group("batching_interaction")
        base = load_config(ROOT / "configs/default.toml")
        manifest = source_manifest(base)

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "base.json").write_text(json.dumps(base))
            (root / "workload.json").write_text(json.dumps(manifest))
            spec = [
                "format_version=1",
                'base_config="base.json"',
                'purpose="development_correctness"',
                "repetitions=1",
                "run_order_seed=42",
            ]
            for identifier, config in storage.items():
                spec += [
                    "[[conditions]]",
                    f'id="{identifier}"',
                    'manifest="workload.json"',
                    'partition_policy="'
                    + config["execution"]["partition_policy"]
                    + '"',
                    f'chunk_width={config["batching"]["chunk_width"]}',
                ]

            spec += [
                "[[comparisons]]",
                'id="batching"',
                'kind="batching_interaction"',
                "conditions=" + json.dumps(list(storage)),
            ]
            (root / "spec.toml").write_text("\n".join(spec))
            campaign = root / "campaign"
            plan = freeze_campaign(root / "spec.toml", campaign)

            self.assertEqual(len(plan["order"]), 4)
            pending = report_campaign(campaign)

            self.assertFalse(pending["batching_interactions"][0]["complete"])
            fake = {row["condition_id"]: row for row in synthetic}
            for run in plan["order"]:
                attempt = campaign / "attempts" / run["run_id"] / "attempt-0001"
                (attempt / "result").mkdir(parents=True)
                artifacts = {
                    "status.json": dict(success=True),
                    "result/plans.json": {"fixed": "graph"},
                    "result/accepted.json": dict(summaries={"report": "hash"}),
                    "result/quality.json": dict(
                        mean=dict(fmeasure=0.5), human_review_status="pending"
                    ),
                }
                for name, value in artifacts.items():
                    (attempt / name).write_text(json.dumps(value))

            def validated_metrics(directory, saved_plan, condition, attempt):
                row = fake[condition["id"]]

                return dict(
                    complete_job_seconds=row["complete_job_seconds"],
                    documents_per_second=1,
                    source_tokens_per_second=1,
                    documents_per_allocated_gpu_hour=1,
                    llm_stage_seconds=1,
                    work=row["work"],
                    driver_phases={},
                    document_partition_tasks=dict(max_to_median=1),
                    realized_batch_widths=row["realized_batch_widths"],
                )

            with patch(
                "spark_llm_summarization.experiments.analysis.validate_attempt",
                side_effect=validated_metrics,
            ):
                complete = report_campaign(campaign)

            self.assertTrue(complete["batching_interactions"][0]["complete"])
            self.assertEqual(
                complete["batching_interactions"][0][
                    "change_in_policy_benefit_seconds"
                ]["median"],
                10,
            )


if __name__ == "__main__":
    unittest.main()
