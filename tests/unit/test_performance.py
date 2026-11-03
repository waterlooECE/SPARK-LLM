"""Offline work context retains denominators, partial batches and absent evidence."""

from copy import deepcopy
import unittest

from spark_llm_summarization.experiments.performance import (
    METRIC_DEFINITIONS,
    work_aware_metrics,
)


class WorkAwarePerformanceTests(unittest.TestCase):
    def setUp(self):
        self.metrics = {
            "complete_job_seconds": 20,
            "allocated_gpus": 3,
            "work": {"chunk_calls": 7, "merge_calls": 3, "generated_tokens": 200},
            "work_by_stage": {
                "chunk": {
                    "generated_tokens": 140,
                    "input_tokens": 84,
                    "padding_tokens": 16,
                    "eos_inactive_slots": 35,
                    "gpu_execution_seconds": 4,
                },
                "merge": {"generated_tokens": 60},
            },
            "realized_batch_widths": {"1": 4, "2": 1, "4": 1},
            "workers": {
                "first": {
                    "end_of_job_drain_seconds": 8,
                    "sampled_device_memory_peak_bytes": 9,
                    "pytorch_peak_allocated_bytes": 12,
                    "pytorch_peak_reserved_bytes": 18,
                },
                "second": {
                    "end_of_job_drain_seconds": 3,
                    "sampled_device_memory_peak_bytes": 5,
                    "pytorch_peak_allocated_bytes": 6,
                    "pytorch_peak_reserved_bytes": 7,
                },
                "last": {
                    "end_of_job_drain_seconds": 0,
                    "sampled_device_memory_peak_bytes": None,
                    "pytorch_peak_allocated_bytes": None,
                    "pytorch_peak_reserved_bytes": None,
                },
            },
        }

    def test_partial_batches_exclude_scalar_merges_and_keep_distinct_rates(self):
        original = deepcopy(self.metrics)

        report = work_aware_metrics(self.metrics, 4)

        self.assertEqual(report["chunk_batch_histogram"], {"1": 1, "2": 1, "4": 1})
        self.assertEqual(report["physical_chunk_batches"], 3)
        self.assertEqual(report["achieved_max_chunk_width"], 4)
        self.assertAlmostEqual(report["mean_chunk_batch_width"], 7 / 3)
        self.assertAlmostEqual(report["full_chunk_batch_percent"], 100 / 3)
        self.assertEqual(report["partial_chunk_batches"], 2)
        self.assertEqual(report["generated_tokens_per_second"], 10)
        self.assertAlmostEqual(
            report["generated_tokens_per_allocated_gpu_second"], 10 / 3
        )
        self.assertEqual(report["chunk_requests_per_generation_second"], 7 / 4)
        self.assertEqual(report["chunk_generated_tokens_per_generation_second"], 35)
        self.assertEqual(report["padding_input_slot_percent"], 16)
        self.assertEqual(report["inactive_generation_slot_percent"], 20)
        self.assertEqual(self.metrics, original)
        self.assertTrue(set(report).issubset(METRIC_DEFINITIONS))

    def test_changed_generated_work_is_visible_despite_equal_runtime_and_calls(self):
        baseline = work_aware_metrics(self.metrics, 4)
        self.metrics["work"]["generated_tokens"] = 130
        self.metrics["work_by_stage"]["chunk"]["generated_tokens"] = 70

        candidate = work_aware_metrics(self.metrics, 4)

        self.assertEqual(
            candidate["physical_chunk_batches"], baseline["physical_chunk_batches"]
        )
        self.assertEqual(candidate["generated_tokens_per_second"], 6.5)
        self.assertEqual(candidate["chunk_generated_tokens"], 70)
        self.assertEqual(candidate["merge_generated_tokens"], 60)
        self.assertNotEqual(
            candidate["inactive_generation_slot_percent"],
            baseline["inactive_generation_slot_percent"],
        )

    def test_scalar_batches_and_workload_without_merges(self):
        self.metrics["realized_batch_widths"] = {"1": 10}
        scalar = work_aware_metrics(self.metrics, 1)

        self.assertEqual(scalar["mean_chunk_batch_width"], 1)
        self.assertEqual(scalar["physical_chunk_batches"], 7)
        self.assertEqual(scalar["full_chunk_batch_percent"], 100)
        self.assertEqual(scalar["partial_chunk_batches"], 0)

        del self.metrics["work"]["merge_calls"]
        del self.metrics["work_by_stage"]["merge"]
        self.metrics["work"]["generated_tokens"] = 140
        self.metrics["realized_batch_widths"] = {"1": 7}
        no_merge = work_aware_metrics(self.metrics, 1)

        self.assertEqual(no_merge["merge_generated_tokens"], 0)
        self.assertEqual(no_merge["physical_chunk_batches"], 7)

    def test_zero_slot_and_generation_denominators_remain_unavailable(self):
        self.metrics["work"]["generated_tokens"] = 0
        self.metrics["work_by_stage"]["chunk"] = {
            "generated_tokens": 0,
            "input_tokens": 0,
            "padding_tokens": 0,
            "eos_inactive_slots": 0,
            "gpu_execution_seconds": 0,
        }
        self.metrics["work_by_stage"]["merge"]["generated_tokens"] = 0

        report = work_aware_metrics(self.metrics, 4)

        self.assertEqual(report["generated_tokens_per_second"], 0)
        for key in (
            "padding_input_slot_percent",
            "inactive_generation_slot_percent",
            "chunk_requests_per_generation_second",
            "chunk_generated_tokens_per_generation_second",
        ):
            self.assertIsNone(report[key], key)

    def test_memory_peaks_and_worker_tails_keep_their_separate_meanings(self):
        report = work_aware_metrics(self.metrics, 4)

        self.assertEqual(report["peak_sampled_device_memory_bytes"], 9)
        self.assertEqual(report["pytorch_peak_allocated_bytes"], 12)
        self.assertEqual(report["pytorch_peak_reserved_bytes"], 18)
        self.assertEqual(report["average_worker_drain_seconds"], 11 / 3)
        self.assertEqual(report["final_worker_only_seconds"], 3)

        self.metrics["workers"] = {"last": self.metrics["workers"]["last"]}
        one_worker = work_aware_metrics(self.metrics, 4)

        self.assertIsNone(one_worker["pytorch_peak_allocated_bytes"])
        self.assertEqual(one_worker["final_worker_only_seconds"], 0)

    def test_missing_evidence_is_not_replaced_with_zero(self):
        for section, key in (
            (self.metrics, "work_by_stage"),
            (self.metrics["work_by_stage"]["chunk"], "padding_tokens"),
            (self.metrics["workers"]["first"], "pytorch_peak_reserved_bytes"),
        ):
            original = section.pop(key)
            with self.subTest(key=key), self.assertRaises(KeyError):
                work_aware_metrics(self.metrics, 4)
            section[key] = original

        del self.metrics["work_by_stage"]["merge"]
        with self.assertRaisesRegex(ValueError, "merge-stage"):
            work_aware_metrics(self.metrics, 4)

    def test_rejects_invalid_denominators_counters_and_observed_durations(self):
        invalid = [
            (self.metrics, "complete_job_seconds", 0),
            (self.metrics, "complete_job_seconds", float("nan")),
            (self.metrics, "allocated_gpus", True),
            (self.metrics["work"], "generated_tokens", -1),
            (
                self.metrics["work_by_stage"]["chunk"],
                "gpu_execution_seconds",
                float("inf"),
            ),
            (self.metrics["workers"]["first"], "end_of_job_drain_seconds", -1),
            (self.metrics["workers"]["first"], "pytorch_peak_allocated_bytes", -1),
        ]
        for section, key, value in invalid:
            original = section[key]
            section[key] = value
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                work_aware_metrics(self.metrics, 4)
            section[key] = original

        for width in (0, True, 1.5):
            with self.subTest(width=width), self.assertRaises(ValueError):
                work_aware_metrics(self.metrics, width)
