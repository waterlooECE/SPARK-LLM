from copy import deepcopy
from pathlib import Path
import unittest

from spark_llm_summarization.config import QUANTIZATION_PACKAGES, load_config
from spark_llm_summarization.experiments.comparisons import validate_comparisons
from spark_llm_summarization.experiments.export_data import comparison_points
from spark_llm_summarization.experiments.quantization import quantization_reports


ROOT = Path(__file__).resolve().parents[2]


class QuantizationComparisonTests(unittest.TestCase):
    def group(self):
        storage, conditions, rows = {}, [], []
        base = load_config(ROOT / "configs/default.toml")
        base["execution"]["partition_policy"] = "token_balanced"
        base["runtime"]["packages"].update(QUANTIZATION_PACKAGES)

        for format, width, duration in (
            ("fp16", 1, 120),
            ("fp16", 2, 80),
            ("nf4", 1, 140),
            ("nf4", 2, 90),
            ("nf4", 4, 65),
        ):
            identifier = f"{format}-b{width}"
            config = deepcopy(base)
            config["model"]["weight_format"] = format
            config["batching"]["chunk_width"] = width
            memory = (1000 if format == "fp16" else 500) * width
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
            rows.append(
                dict(
                    condition_id=identifier,
                    run_id=identifier,
                    repetition=1,
                    policy="token_balanced",
                    state="success",
                    plan_sha256="fixed-source-graph",
                    complete_job_seconds=duration,
                    work=dict(
                        chunk_calls=8,
                        merge_calls=1,
                        generated_tokens=180 if format == "fp16" else 170,
                    ),
                    work_by_stage=dict(
                        chunk=dict(generated_tokens=160 if format == "fp16" else 150),
                        merge=dict(generated_tokens=20),
                    ),
                    worker_memory_peaks=dict(
                        worker=dict(
                            pytorch_peak_allocated_bytes=memory,
                            pytorch_peak_reserved_bytes=2 * memory,
                            sampled_device_memory_peak_bytes=3 * memory,
                        )
                    ),
                    realized_batch_widths=(
                        {"1": 9} if width == 1 else {"1": 1, str(width): 8 // width}
                    ),
                    rouge_l_f1=0.4 if format == "fp16" else 0.39,
                    human_review_status="pending",
                    output_hashes=dict(document=identifier),
                )
            )

        group = dict(
            id="weights", kind="quantization_batching", conditions=list(storage)
        )

        return (
            storage,
            dict(conditions=conditions, comparisons=[group], repetitions=1),
            rows,
        )

    def test_common_width_and_within_format_effects_keep_work_memory_and_quality(self):
        storage, plan, rows = self.group()
        validate_comparisons(
            plan["comparisons"], plan["conditions"], storage.__getitem__
        )
        report = quantization_reports(plan, rows, storage.__getitem__)[0]

        self.assertTrue(report["complete"])
        self.assertEqual(report["common_chunk_widths"], [1, 2])
        self.assertEqual(report["chunk_widths"]["nf4"], [1, 2, 4])
        effect = report["weight_format_effects"][0]

        self.assertEqual(effect["seconds_saved"]["median"], -20)
        pair = effect["repetitions"][0]

        self.assertTrue(pair["processing_graph_equal"])
        self.assertFalse(pair["output_hashes_equal"])
        self.assertLess(pair["rouge_l_f1_difference"], 0)
        self.assertEqual(pair["candidate"]["weight_format"], "nf4")
        self.assertEqual(pair["candidate"]["human_review_status"], "pending")
        self.assertEqual(
            pair["candidate"]["worker_memory_peaks"]["worker"][
                "pytorch_peak_allocated_bytes"
            ],
            500,
        )
        self.assertEqual(pair["candidate"]["work"]["generated_tokens"], 170)
        wide = report["batching_by_weight_format"][-1]

        self.assertEqual(wide["chunk_width"], 4)
        self.assertEqual(
            wide["repetitions"][0]["candidate"]["chunk_batch_histogram"], {"4": 2}
        )
        exported = comparison_points(
            dict(
                quantization_batching=[report],
                policy_comparisons=[],
                strong_scaling=[],
                weak_scaling=[],
                workload_size=[],
            ),
            plan,
        )

        self.assertEqual(
            {point["kind"] for point in exported},
            {"quantization", "quantization_batching"},
        )
        self.assertTrue(all(point["observations"][0]["run_ids"] for point in exported))

    def test_failed_wider_cell_keeps_common_width_comparisons_and_does_not_supply_numbers(
        self,
    ):
        storage, plan, rows = self.group()
        rows[-1]["state"] = "failed"
        report = quantization_reports(plan, rows, storage.__getitem__)[0]

        self.assertFalse(report["complete"])
        self.assertTrue(
            all(point["complete"] for point in report["weight_format_effects"])
        )
        missing = report["batching_by_weight_format"][-1]

        self.assertEqual(missing["speedup"]["n"], 0)
        self.assertEqual(
            missing["incomplete_repetitions"][0]["unavailable_conditions"],
            {"nf4-b4": "failed"},
        )

    def test_fixed_controls_membership_and_common_width_coverage_are_required(self):
        for fault in (
            "source",
            "membership",
            "chunk_size",
            "packages",
            "policy",
            "missing_common_width",
            "duplicate_cell",
        ):
            storage, plan, _ = self.group()

            if fault in {"source", "membership"}:
                plan["conditions"][-1][
                    "manifest_sha256" if fault == "source" else "assignments_sha256"
                ] = "changed"
            elif fault == "chunk_size":
                storage["nf4-b4"]["chunking"]["max_source_tokens"] = 4096
            elif fault == "packages":
                del storage["fp16-b1"]["runtime"]["packages"]["bitsandbytes"]
            elif fault == "policy":
                storage["nf4-b4"]["execution"]["partition_policy"] = "equal_count"
            elif fault == "missing_common_width":
                plan["comparisons"][0]["conditions"].remove("nf4-b2")
            else:
                storage["nf4-b4"]["batching"]["chunk_width"] = 2

            with self.subTest(fault=fault), self.assertRaises(ValueError):
                validate_comparisons(
                    plan["comparisons"], plan["conditions"], storage.__getitem__
                )

    def test_changed_graph_and_duplicate_successful_repetitions_are_rejected(self):
        storage, plan, rows = self.group()
        rows[-1]["plan_sha256"] = "different-graph"

        with self.assertRaisesRegex(ValueError, "processing graph"):
            quantization_reports(plan, rows, storage.__getitem__)

        rows[-1]["plan_sha256"] = "fixed-source-graph"

        with self.assertRaisesRegex(ValueError, "Duplicate"):
            quantization_reports(plan, rows + [rows[0]], storage.__getitem__)

        with self.assertRaisesRegex(ValueError, "Duplicate"):
            quantization_reports(
                plan, [{**rows[0], "state": "failed"}, *rows], storage.__getitem__
            )


if __name__ == "__main__":
    unittest.main()
