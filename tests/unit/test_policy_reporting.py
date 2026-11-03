"""Matched policy summaries follow the declared estimands and retain missing pairs."""

from copy import deepcopy
import math
import unittest

from spark_llm_summarization.artifacts import read_json
from spark_llm_summarization.experiments.analysis import (
    _policy_comparisons,
    summarize_campaign,
)
from tests.fixtures.campaigns import CampaignFixture


class PolicyReportingTests(unittest.TestCase):
    def group(self, key="workload-k12", *, manifest="source-one", partitions=12):
        return {
            key + "-" + policy: dict(
                id=key + "-" + policy,
                pair_key=key,
                policy=policy,
                manifest_sha256=manifest,
                profile="natural",
                gpu_workers=3,
                partitions=partitions,
            )
            for policy in ("equal_count", "token_balanced")
        }

    def record(self, key, policy, repetition, seconds=None, *, state="success"):
        row = dict(
            run_id=f"r{repetition:03d}-{key}-{policy}",
            pair_key=key,
            policy=policy,
            repetition=repetition,
            state=state,
        )
        if state == "success":
            row.update(
                complete_job_seconds=seconds,
                plan_sha256="fixed-graph",
                work=dict(generated_tokens=100),
                output_hashes={"report": policy},
                rouge_l_f1=0.5,
                start_wall_time_ns=10**18
                + repetition * 1000 * 10**9
                + (200 * 10**9 if policy == "token_balanced" else 0),
            )

        return row

    def test_signed_log_ratios_and_summaries_use_each_matched_repetition(self):
        conditions = self.group()
        rows = [
            self.record("workload-k12", policy, repetition, seconds)
            for repetition, durations in enumerate(((100, 50), (50, 50), (50, 100)), 1)
            for policy, seconds in zip(("equal_count", "token_balanced"), durations)
        ]

        report = _policy_comparisons(conditions, rows, 3)[0]

        self.assertTrue(report["complete"])
        self.assertEqual(report["expected_repetitions"], 3)
        self.assertEqual(report["completed_repetitions"], 3)
        self.assertEqual(report["incomplete_repetitions"], [])
        for pair, expected in zip(
            report["repetitions"], (math.log(2), 0, -math.log(2))
        ):
            self.assertAlmostEqual(pair["log_time_ratio"], expected)

        self.assertEqual(report["log_time_ratio"]["n"], 3)
        self.assertAlmostEqual(report["log_time_ratio"]["minimum"], -math.log(2))
        self.assertEqual(report["log_time_ratio"]["median"], 0)
        self.assertAlmostEqual(report["log_time_ratio"]["maximum"], math.log(2))
        self.assertEqual(report["manifest_sha256"], "source-one")
        self.assertEqual(report["partitions"], 12)
        self.assertEqual(report["gpu_workers"], 3)

    def test_unavailable_pairs_keep_states_without_one_sided_estimates(self):
        conditions = self.group()
        rows = []
        for repetition, state in enumerate(("pending", "failed", "invalid"), 1):
            rows.append(self.record("workload-k12", "equal_count", repetition, 100))
            rows.append(
                self.record("workload-k12", "token_balanced", repetition, state=state)
            )

        report = _policy_comparisons(conditions, rows, 3)[0]

        self.assertFalse(report["complete"])
        self.assertEqual(report["completed_repetitions"], 0)
        self.assertEqual(report["repetitions"], [])
        self.assertEqual(report["log_time_ratio"]["n"], 0)
        self.assertIsNone(report["log_time_ratio"]["median"])
        for pair, state in zip(
            report["incomplete_repetitions"], ("pending", "failed", "invalid")
        ):
            self.assertEqual(pair["equal_count_state"], "success")
            self.assertEqual(pair["token_balanced_state"], state)
            self.assertEqual(pair["unavailable_runs"], [pair["token_balanced_run"]])
            self.assertNotIn("log_time_ratio", pair)
            self.assertNotIn("seconds_saved", pair)

    def test_clocks_remain_unavailable_in_legacy_rows(self):
        rows = [
            self.record("workload-k12", "equal_count", 1, 100),
            self.record("workload-k12", "token_balanced", 1, 50),
        ]
        del rows[0]["start_wall_time_ns"]

        pair = _policy_comparisons(self.group(), rows, 1)[0]["repetitions"][0]

        self.assertIsNone(pair["equal_count_start_wall_time_ns"])
        self.assertIsNotNone(pair["token_balanced_start_wall_time_ns"])
        self.assertIsNone(pair["start_gap_seconds"])

    def test_available_policy_pair_has_clocks_while_cross_k_partner_is_pending(self):
        conditions = self.group()
        conditions.update(self.group("workload-k3", partitions=3))
        rows = [
            self.record("workload-k12", "equal_count", 1, 100),
            self.record("workload-k12", "token_balanced", 1, 50),
            self.record("workload-k3", "equal_count", 1, state="pending"),
            self.record("workload-k3", "token_balanced", 1, state="pending"),
        ]

        reports = {
            report["partitions"]: report
            for report in _policy_comparisons(conditions, rows, 1)
        }

        self.assertFalse(reports[3]["complete"])
        self.assertEqual(reports[3]["log_time_ratio"]["n"], 0)
        pair = reports[12]["repetitions"][0]
        self.assertEqual(pair["start_gap_seconds"], 200)
        self.assertEqual(pair["equal_count_start_wall_time_ns"], 10**18 + 1000 * 10**9)
        self.assertEqual(
            pair["token_balanced_start_wall_time_ns"], 10**18 + 1200 * 10**9
        )

    def test_manifest_and_partition_groups_are_not_pooled(self):
        conditions, rows = {}, []
        for key, manifest, partitions, seconds in (
            ("source-one-k3", "source-one", 3, 200),
            ("source-one-k12", "source-one", 12, 100),
            ("source-two-k3", "source-two", 3, 50),
        ):
            conditions.update(self.group(key, manifest=manifest, partitions=partitions))
            rows.extend(
                (
                    self.record(key, "equal_count", 1, seconds),
                    self.record(key, "token_balanced", 1, 100),
                )
            )

        reports = {
            (report["manifest_sha256"], report["partitions"]): report
            for report in _policy_comparisons(conditions, rows, 1)
        }

        self.assertEqual(len(reports), 3)
        self.assertAlmostEqual(
            reports["source-one", 3]["log_time_ratio"]["median"], math.log(2)
        )
        self.assertEqual(reports["source-one", 12]["log_time_ratio"]["median"], 0)
        self.assertAlmostEqual(
            reports["source-two", 3]["log_time_ratio"]["median"], -math.log(2)
        )

    def test_duplicate_policy_rows_fail_instead_of_replacing_an_attempt(self):
        rows = [
            self.record("workload-k12", "equal_count", 1, 100),
            self.record("workload-k12", "token_balanced", 1, 50),
        ]
        rows.append(deepcopy(rows[0]))
        rows[-1]["state"] = "failed"

        with self.assertRaisesRegex(ValueError, "Duplicate policy record"):
            _policy_comparisons(self.group(), rows, 1)

    def test_nonpositive_or_nonfinite_times_cannot_supply_log_ratios(self):
        for seconds in (0, -1, float("inf"), float("nan")):
            rows = [
                self.record("workload-k12", "equal_count", 1, 100),
                self.record("workload-k12", "token_balanced", 1, seconds),
            ]
            with (
                self.subTest(seconds=seconds),
                self.assertRaisesRegex(ValueError, "finite and positive"),
            ):
                _policy_comparisons(self.group(), rows, 1)


class PolicyTimestampLoadingTests(CampaignFixture, unittest.TestCase):
    def test_scalar_runs_retain_the_original_saved_start_timestamps(self):
        campaign, _ = self.freeze(repetitions=1)
        self.execute(campaign, executor=self.successful_executor)

        report = summarize_campaign(campaign)

        self.assertTrue(report["complete"])
        for run in report["runs"]:
            timing_path = campaign / run["result"] / "timing.json"
            timing = read_json(timing_path)
            self.assertEqual(run["start_wall_time_ns"], timing["start_wall_time_ns"])

        for comparison in report["policy_comparisons"]:
            pair = comparison["repetitions"][0]
            self.assertIsNotNone(pair["start_gap_seconds"])
            self.assertIsNotNone(pair["equal_count_start_wall_time_ns"])
            self.assertIsNotNone(pair["token_balanced_start_wall_time_ns"])


if __name__ == "__main__":
    unittest.main()
