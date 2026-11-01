"""Checks for paired interpretation and descriptive review without timing exclusions."""

import statistics
import unittest

from spark_llm_summarization.experiments.study_diagnostics import (
    condition_statistics,
    matched_effects,
)


def observation(condition, repetition, seconds, output_hash="same"):
    return dict(
        campaign="principal",
        condition_id=condition,
        run_id=f"r{repetition}-{condition}",
        repetition=repetition,
        complete_job_seconds=seconds,
        generated_tokens=100,
        summary_set_sha256=output_hash,
        average_worker_drain_seconds=seconds / 10,
        final_worker_only_seconds=seconds / 5,
        start_wall_time_ns=repetition * 10**12,
    )


class StudyDiagnosticsTests(unittest.TestCase):
    def test_effect_uses_matched_repetitions_instead_of_ratio_of_medians(self):
        rows = [observation("a", i, t) for i, t in enumerate([100, 200, 300], 1)]
        rows += [observation("b", i, t) for i, t in enumerate([110, 100, 310], 1)]

        result = matched_effects(rows, "a", "b")

        expected = statistics.median([-10, 50, -100 / 30])
        self.assertAlmostEqual(result["percent_time_saved"]["median"], expected)
        self.assertNotAlmostEqual(result["percent_time_saved"]["median"], 45)
        self.assertEqual([p["repetition"] for p in result["pairs"]], [1, 2, 3])

    def test_missing_partner_is_not_silently_omitted(self):
        rows = [
            observation("a", 1, 100),
            observation("a", 2, 100),
            observation("b", 1, 90),
        ]

        with self.assertRaises(ValueError):
            matched_effects(rows, "a", "b")

    def test_range_ranks_both_fast_and_slow_variation_without_exclusions(self):
        rows = [observation("a", i, t) for i, t in enumerate([100, 100, 50], 1)]
        rows += [observation("b", i, t) for i, t in enumerate([100, 101, 100], 1)]

        review = condition_statistics(rows)

        self.assertEqual(review[0]["condition_id"], "a")
        self.assertEqual(review[0]["relative_range_percent"], 50)
        self.assertTrue(
            all(not row["required_rerun"] and not row["excluded"] for row in review)
        )

    def test_output_changes_remain_visible_without_becoming_timing_failures(self):
        rows = [observation("a", 1, 100), observation("a", 2, 100, "changed")]

        review = condition_statistics(rows)

        self.assertEqual(review[0]["output_sets"], 2)
        self.assertFalse(review[0]["required_rerun"])
        self.assertFalse(review[0]["excluded"])


if __name__ == "__main__":
    unittest.main()
