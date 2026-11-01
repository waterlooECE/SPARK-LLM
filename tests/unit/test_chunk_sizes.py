from copy import deepcopy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from spark_llm_summarization.config import load_config
from spark_llm_summarization.experiments.capacity import main as capacity_main
from spark_llm_summarization.experiments.chunk_sizes import chunk_size_reports
from spark_llm_summarization.experiments.comparisons import validate_comparisons


ROOT = Path(__file__).resolve().parents[2]


class ChunkSizeTests(unittest.TestCase):
    def group(self):
        storage, conditions, rows = {}, [], []
        base = load_config(ROOT / "configs/default.toml")

        for size, durations in ((1024, (120, 80)), (2048, (90, 60)), (4096, (70, 55))):
            for width, duration in zip((1, 2), durations):
                identifier = f"s{size}-b{width}"
                config = deepcopy(base)
                config["execution"]["partition_policy"] = "token_balanced"
                config["chunking"]["max_source_tokens"] = size
                config["batching"]["chunk_width"] = width
                storage[identifier] = config
                conditions.append(
                    dict(
                        id=identifier,
                        policy="token_balanced",
                        config=identifier,
                        manifest_sha256="same-source",
                        assignments_sha256="same-membership",
                        gpu_workers=3,
                        partitions=12,
                    )
                )
                chunks = 8192 // size
                rows.append(
                    dict(
                        condition_id=identifier,
                        run_id=identifier,
                        repetition=1,
                        policy="token_balanced",
                        state="success",
                        plan_sha256=f"graph-{size}",
                        complete_job_seconds=duration,
                        work=dict(
                            chunk_calls=chunks,
                            merge_calls=1,
                            generated_tokens=(chunks + 1) * 20,
                            padding_tokens=width - 1,
                            eos_inactive_slots=width,
                        ),
                        work_by_stage={
                            "chunk": {"generated_tokens": chunks * 20},
                            "merge": {"generated_tokens": 20},
                        },
                        worker_memory_peaks={
                            "worker": dict(
                                pytorch_peak_allocated_bytes=size * width * 10,
                                pytorch_peak_reserved_bytes=size * width * 20,
                                sampled_device_memory_peak_bytes=size * width * 30,
                            )
                        },
                        realized_batch_widths=(
                            {"1": chunks + 1}
                            if width == 1
                            else {"1": 1, "2": chunks // 2}
                        ),
                        rouge_l_f1=0.40 + size / 100000 + width / 1000,
                        human_review_status="pending",
                        output_hashes={"document": identifier},
                    )
                )

        group = dict(id="sizes", kind="chunk_size_batching", conditions=list(storage))

        return (
            storage,
            dict(conditions=conditions, comparisons=[group], repetitions=1),
            rows,
        )

    def report(self, storage, plan, rows):
        return chunk_size_reports(plan, rows, storage.__getitem__)[0]

    def test_size_effects_allow_changed_graphs_and_keep_batching_matched_with_work_quality_and_memory(
        self,
    ):
        storage, plan, rows = self.group()
        validate_comparisons(
            plan["comparisons"], plan["conditions"], storage.__getitem__
        )
        report = self.report(storage, plan, rows)

        self.assertTrue(report["complete"])
        self.assertEqual(report["chunk_source_tokens"], [1024, 2048, 4096])
        batching = report["batching_by_chunk_size"][0]

        self.assertEqual(batching["seconds_saved"]["median"], 40)
        self.assertEqual(batching["speedup"]["median"], 1.5)
        pair = batching["repetitions"][0]

        self.assertTrue(pair["processing_graph_equal"])
        self.assertFalse(pair["output_hashes_equal"])
        self.assertEqual(pair["candidate"]["chunk_batch_histogram"], {"2": 4})
        self.assertEqual(
            pair["candidate"]["worker_memory_peaks"]["worker"][
                "pytorch_peak_allocated_bytes"
            ],
            20480,
        )
        self.assertEqual(pair["candidate"]["human_review_status"], "pending")
        effect = report["chunk_size_effects"][0]

        self.assertEqual(effect["reference_chunk_source_tokens"], 1024)
        self.assertEqual(effect["seconds_saved"]["median"], 30)
        pair = effect["repetitions"][0]

        self.assertFalse(pair["processing_graph_equal"])
        self.assertNotEqual(pair["baseline"]["work"], pair["candidate"]["work"])
        self.assertNotEqual(pair["rouge_l_f1_difference"], 0)

    def test_failed_large_cell_retains_feasible_pairs_and_explicit_incomplete_states(
        self,
    ):
        storage, plan, rows = self.group()
        rows[-1] = {**rows[-1], "state": "failed"}
        report = self.report(storage, plan, rows)

        self.assertFalse(report["complete"])
        self.assertTrue(report["batching_by_chunk_size"][0]["complete"])
        missing = report["batching_by_chunk_size"][-1]

        self.assertFalse(missing["complete"])
        self.assertEqual(missing["speedup"]["n"], 0)
        self.assertEqual(
            missing["incomplete_repetitions"][0]["unavailable_conditions"],
            {"s4096-b2": "failed"},
        )
        self.assertTrue(report["chunk_size_effects"][1]["complete"])
        self.assertFalse(report["chunk_size_effects"][-1]["complete"])

    def test_different_repetitions_cannot_supply_a_pair(self):
        storage, plan, rows = self.group()
        plan["repetitions"] = 2
        rows[-1]["repetition"] = 2
        missing = self.report(storage, plan, rows)["batching_by_chunk_size"][-1]

        self.assertEqual(missing["completed_repetitions"], 0)
        self.assertEqual(len(missing["incomplete_repetitions"]), 2)

    def test_fixed_size_graph_changes_and_duplicate_rows_are_rejected(self):
        storage, plan, rows = self.group()

        with self.assertRaisesRegex(ValueError, "Duplicate"):
            self.report(storage, plan, [*rows, rows[0]])

        with self.assertRaisesRegex(ValueError, "Duplicate"):
            self.report(storage, plan, [*rows, {**rows[0], "state": "failed"}])

        rows[-1]["plan_sha256"] = "changed-at-same-size"

        with self.assertRaisesRegex(ValueError, "graph"):
            self.report(storage, plan, rows)

    def test_invalid_grids_and_changed_controls_are_rejected(self):
        for corruption in (
            "source",
            "membership",
            "policy",
            "output",
            "merge",
            "admission",
            "schedule",
            "missing_cell",
            "width",
            "zero_size",
        ):
            storage, plan, _ = self.group()
            condition = plan["conditions"][-1]
            config = storage[condition["config"]]

            if corruption == "source":
                condition["manifest_sha256"] = "other"
            elif corruption == "membership":
                condition["assignments_sha256"] = "other"
            elif corruption == "policy":
                config["execution"]["partition_policy"] = condition["policy"] = (
                    "equal_count"
                )
            elif corruption == "output":
                config["generation"]["max_new_tokens"] += 1
            elif corruption == "merge":
                config["merge"]["max_source_tokens"] -= 1
            elif corruption == "admission":
                config["batching"]["max_inflight_documents"] += 1
            elif corruption == "schedule":
                config["execution"]["scheduling_mode"] = "independent_chunks"
            elif corruption == "missing_cell":
                plan["comparisons"][0]["conditions"].pop()
            elif corruption == "width":
                config["batching"]["chunk_width"] = 4
            else:
                config["chunking"]["max_source_tokens"] = 0

            with self.subTest(corruption=corruption), self.assertRaises(ValueError):
                validate_comparisons(
                    plan["comparisons"], plan["conditions"], storage.__getitem__
                )

    def test_capacity_override_is_saved_and_failure_does_not_reduce_it(self):
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "capacity"
            argv = [
                "check_batch_capacity",
                "--config",
                str(ROOT / "configs/default.toml"),
                "--chunk-source-tokens",
                "4096",
                "--output",
                str(output),
            ]
            with (
                patch("sys.argv", argv),
                patch("pyspark.SparkConf"),
                patch("pyspark.SparkContext.getOrCreate") as context,
                patch(
                    "spark_llm_summarization.experiments.capacity.initialize_worker_pool",
                    side_effect=RuntimeError("fixture capacity failure"),
                ),
            ):
                with self.assertRaisesRegex(RuntimeError, "fixture capacity failure"):
                    capacity_main()

                context.return_value.stop.assert_called_once()

            saved = json.loads((output / "resolved-config.json").read_text())

            self.assertEqual(saved["chunking"]["max_source_tokens"], 4096)
            self.assertIn(
                "fixture capacity failure", (output / "failure.json").read_text()
            )
            self.assertFalse((output / "capacity.json").exists())


if __name__ == "__main__":
    unittest.main()
