from copy import deepcopy
import json
from pathlib import Path
import shutil
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from spark_llm_summarization.artifacts import fingerprint, read_json
from spark_llm_summarization.config import (
    ConfigurationError,
    load_config,
    validate_config,
)
from spark_llm_summarization.experiments.analysis import report_campaign
from spark_llm_summarization.experiments.runner import freeze_campaign, load_campaign
from spark_llm_summarization.measurement.metrics import compute_cost_metrics
from spark_llm_summarization.partitioning.cost_model import validate_cost_hardware
from spark_llm_summarization.partitioning.estimated_compute import (
    assign_estimated_compute,
)
from spark_llm_summarization.partitioning.planning import plan_assignments
from spark_llm_summarization.summarization.merge import build_merge_plan
from tests.fixtures.cost_models import cost_evidence, source_manifest


ROOT = Path(__file__).resolve().parents[2]


class EstimatedComputeTests(unittest.TestCase):
    def setUp(self):
        self.config = load_config(ROOT / "configs/default.toml")
        self.config["execution"].update(
            gpu_workers=1, partitions=3, partition_policy="estimated_compute"
        )
        self.config["chunking"]["max_source_tokens"] = 4
        self.manifest = source_manifest(self.config)
        self.config["compute_cost"] = cost_evidence(self.config, self.manifest)
        self.documents = [
            SimpleNamespace(
                document_id=row["document_id"], token_count=row["source_token_count"]
            )
            for row in self.manifest["documents"]
        ]

    def plan(self, config=None, manifest=None, **kwargs):
        return plan_assignments(
            self.documents,
            config or self.config,
            manifest=manifest or self.manifest,
            **kwargs,
        )

    def test_greedy_placement_uses_estimated_costs_and_deterministic_ties(self):
        predictions = {
            document.document_id: weight
            for document, weight in zip(self.documents, (2, 9, 9, 16, 16, 23))
        }
        first = assign_estimated_compute(self.documents, predictions, partition_count=3)
        second = assign_estimated_compute(
            self.documents[::-1], predictions, partition_count=3
        )

        self.assertEqual(first, second)
        self.assertEqual([row.partition_id for row in first], [0, 1, 2, 1, 2, 0])
        self.assertEqual(sum(row.source_token_count for row in first), 51)
        for bad in ({}, {**predictions, self.documents[0].document_id: float("nan")}):
            with self.assertRaises(ValueError):
                assign_estimated_compute(self.documents, bad, partition_count=3)

    def test_source_graph_costs_overhead_and_replay_are_recorded(self):
        timings = {}
        assignments, artifact = self.plan(timings=timings, purpose="benchmark")

        self.assertEqual(
            set(timings),
            {
                "cost_model_validation_seconds",
                "cost_estimation_seconds",
                "sort_seconds",
                "greedy_assignment_seconds",
            },
        )
        self.assertEqual(sum(artifact["predicted_partition_seconds"]), 75)
        self.assertEqual(
            [row["merge_calls"] for row in artifact["estimated_work"]],
            [0, 1, 1, 2, 2, 3],
        )
        changed = deepcopy(self.config)
        changed["execution"]["gpu_workers"] = 2

        self.assertEqual(
            self.plan(config=changed, saved=artifact), (assignments, artifact)
        )
        self.assertEqual(self.plan(config=changed)[1], artifact)
        damaged = deepcopy(artifact)
        damaged["cost_model_sha256"] = "other"

        with self.assertRaisesRegex(ValueError, "different cost model"):
            self.plan(saved=damaged)

    def test_corrupt_model_failed_screen_source_drift_and_leakage_are_rejected(self):
        for corruption in (
            "model",
            "screen",
            "source",
            "fit_overlap",
            "held_overlap",
            "controls",
        ):
            config, manifest = deepcopy(self.config), deepcopy(self.manifest)
            evidence = config["compute_cost"]

            if corruption == "model":
                evidence["model"]["coefficients"]["chunk_seconds_per_call"] = 0.1
            elif corruption == "screen":
                evidence["screen"]["held_out_mae_improves"] = False
            elif corruption == "source":
                evidence["model"]["software"][
                    "src/spark_llm_summarization/summarization/inference.py"
                ] = "changed"
                model = evidence["model"]
                model["model_sha256"] = fingerprint(
                    {
                        key: value
                        for key, value in model.items()
                        if key != "model_sha256"
                    }
                )
                evidence["screen"]["model_sha256"] = model["model_sha256"]
            elif corruption in ("fit_overlap", "held_overlap"):
                rows = (
                    evidence["model"]["training_examples"]
                    if corruption == "fit_overlap"
                    else evidence["screen"]["residuals"]
                )
                manifest["documents"][0]["text_sha256"] = rows[0]["text_sha256"]
            else:
                config["prompts"]["chunk"] += " changed"

            with self.subTest(corruption=corruption), self.assertRaises(ValueError):
                self.plan(config=config, manifest=manifest)

    def test_benchmark_scope_graph_and_hardware_must_match_screen(self):
        config = deepcopy(self.config)
        config["execution"]["partitions"] = 4

        with self.assertRaisesRegex(ValueError, "screened target"):
            self.plan(config=config, purpose="benchmark")

        manifest = deepcopy(self.manifest)
        manifest["selection"]["new_selection"] = True

        with self.assertRaisesRegex(ValueError, "screened target"):
            self.plan(manifest=manifest, purpose="benchmark")

        plans = {
            document.document_id: build_merge_plan(
                document.document_id, (document.token_count + 3) // 4, fan_in=3
            )
            for document in self.documents
        }

        with self.assertRaisesRegex(ValueError, "graph"):
            self.plan(plans=plans)

        pool = {
            "allocation": [
                {
                    "environment": {
                        "nvidia_smi": "NVIDIA RTX 3070, GPU-one, fixture-driver, 8192"
                    }
                }
            ]
        }
        validate_cost_hardware(self.config["compute_cost"]["model"], pool)
        pool["allocation"][0]["environment"][
            "nvidia_smi"
        ] = "different GPU, GPU-one, fixture-driver, 8192"

        with self.assertRaisesRegex(ValueError, "hardware"):
            validate_cost_hardware(self.config["compute_cost"]["model"], pool)

        with self.assertRaisesRegex(ValueError, "hardware"):
            validate_cost_hardware(
                self.config["compute_cost"]["model"], {"allocation": []}
            )

    def test_config_rejects_missing_evidence_batching_and_independent_mode(self):
        validate_config(self.config)
        for change in ("evidence", "batch", "mode"):
            config = deepcopy(self.config)

            if change == "evidence":
                del config["compute_cost"]
            elif change == "batch":
                config["batching"]["chunk_width"] = 2
            else:
                config["execution"]["scheduling_mode"] = "independent_chunks"

            with self.assertRaises(ConfigurationError):
                validate_config(config)

    def test_observed_generation_work_keeps_empty_partitions_and_residuals(self):
        _, placement = self.plan()
        calls = {
            row["document_id"]: dict(
                document_id=row["document_id"],
                statistics=dict(
                    batch_width=1, generation_seconds=row["estimated_seconds"] + 1
                ),
            )
            for row in placement["estimated_work"]
        }
        measured = compute_cost_metrics(placement, calls)

        self.assertEqual(len(measured["observed_partition_generation_seconds"]), 3)
        self.assertEqual(sum(measured["observed_partition_generation_seconds"]), 81)
        self.assertTrue(
            all(row["residual_seconds"] == 1 for row in measured["documents"])
        )

        with self.assertRaises(ValueError):
            compute_cost_metrics(placement, {})

    def test_campaign_freezes_model_pairs_abc_and_survives_relocation(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            base = deepcopy(self.config)
            base["execution"]["partition_policy"] = "equal_count"
            del base["compute_cost"]
            for name, value in (
                ("base", base),
                ("workload", self.manifest),
                ("model", self.config["compute_cost"]["model"]),
                ("screen", self.config["compute_cost"]["screen"]),
            ):
                (root / (name + ".json")).write_text(json.dumps(value))

            spec = [
                "format_version=1",
                'base_config="base.json"',
                'purpose="development_correctness"',
                "repetitions=1",
                "run_order_seed=42",
                'compute_cost_model="model.json"',
                'compute_cost_screen="screen.json"',
            ]
            for policy in ("equal_count", "token_balanced", "estimated_compute"):
                spec += [
                    "[[conditions]]",
                    f'id="{policy}"',
                    'manifest="workload.json"',
                    f'partition_policy="{policy}"',
                ]

            (root / "spec.toml").write_text("\n".join(spec))
            plan = freeze_campaign(root / "spec.toml", root / "campaign")

            self.assertEqual(
                len({condition["pair_key"] for condition in plan["conditions"]}), 1
            )
            condition = next(
                row
                for row in plan["conditions"]
                if row["policy"] == "estimated_compute"
            )
            resolved = read_json(root / "campaign" / condition["config"])

            self.assertEqual(resolved["compute_cost"], self.config["compute_cost"])
            moved = root / "moved"
            shutil.move(root / "campaign", moved)

            self.assertEqual(load_campaign(moved), plan)
            metrics = dict(
                complete_job_seconds=10,
                documents_per_second=0.6,
                source_tokens_per_second=5.1,
                documents_per_allocated_gpu_hour=2160,
                llm_stage_seconds=8,
                work=dict(generated_tokens=20),
                driver_phases={},
                document_partition_tasks=dict(max_to_median=1),
            )
            for run in plan["order"]:
                attempt = moved / "attempts" / run["run_id"] / "attempt-0001"
                (attempt / "result").mkdir(parents=True)
                start_ns = 10**18 + run["order_index"] * 200 * 10**9
                elapsed_ns = metrics["complete_job_seconds"] * 10**9
                values = {
                    "status.json": dict(success=True),
                    "result/plans.json": {"same": "graph"},
                    "result/accepted.json": dict(summaries={"a": "hash"}),
                    "result/quality.json": dict(
                        mean=dict(fmeasure=0.5), human_review_status="pending"
                    ),
                    "result/timing.json": dict(
                        start_wall_time_ns=start_ns,
                        finish_wall_time_ns=start_ns + elapsed_ns,
                        start_monotonic_ns=start_ns,
                        finish_monotonic_ns=start_ns + elapsed_ns,
                        complete_job_seconds=metrics["complete_job_seconds"],
                        phases={},
                    ),
                }
                for name, value in values.items():
                    (attempt / name).write_text(json.dumps(value))

            with patch(
                "spark_llm_summarization.experiments.analysis.validate_attempt",
                return_value=metrics,
            ):
                report = report_campaign(moved)

            self.assertTrue(report["policy_comparisons"][0]["complete"])
            self.assertEqual(len(report["compute_policy_comparisons"]), 2)
            self.assertTrue(
                all(pair["complete"] for pair in report["compute_policy_comparisons"])
            )
            c_run = next(
                run
                for run in plan["order"]
                if run["condition_id"] == "estimated_compute"
            )
            (
                moved / "attempts" / c_run["run_id"] / "attempt-0001/status.json"
            ).write_text(json.dumps(dict(success=False)))
            with patch(
                "spark_llm_summarization.experiments.analysis.validate_attempt",
                return_value=metrics,
            ):
                partial = report_campaign(moved)

            self.assertTrue(partial["policy_comparisons"][0]["complete"])
            self.assertTrue(
                all(
                    not pair["complete"]
                    for pair in partial["compute_policy_comparisons"]
                )
            )
            frozen = next(
                name
                for name in plan["files"]
                if name.startswith("inputs/compute-cost/")
            )
            (moved / frozen).write_text("{}")

            with self.assertRaisesRegex(ValueError, "changed"):
                load_campaign(moved)


if __name__ == "__main__":
    unittest.main()
