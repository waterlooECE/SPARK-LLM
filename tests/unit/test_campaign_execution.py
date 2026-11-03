"""Campaign execution checks using shared CPU fixtures."""

import unittest

from spark_llm_summarization.artifacts import json_bytes, read_json
from spark_llm_summarization.experiments.analysis import report_campaign
from spark_llm_summarization.experiments.runner import (
    attempt_state,
    attempts_for,
    campaign_lock,
    exclude_attempt,
)
from tests.fixtures.campaigns import CampaignFixture


class CampaignExecutionTests(CampaignFixture, unittest.TestCase):
    def test_stage_boundaries_preserve_randomized_pairs_repetitions_and_resume(self):
        conditions = self.staged_conditions()
        directory, plan = self.freeze(
            conditions=conditions, stage_order=["baseline", "scaling"]
        )
        _, repeated = self.freeze(
            conditions=conditions,
            stage_order=["baseline", "scaling"],
            name="repeated-stages",
        )

        self.assertEqual(plan["order"], repeated["order"])
        self.assertEqual(
            [row["stage"] for row in plan["order"]], ["baseline"] * 6 + ["scaling"] * 6
        )

        for a, b in zip(plan["order"][::2], plan["order"][1::2]):
            self.assertEqual(
                (a["stage"], a["repetition"], a["pair_key"]),
                (b["stage"], b["repetition"], b["pair_key"]),
            )
            self.assertNotEqual(a["condition_id"], b["condition_id"])

        self.assertEqual(
            self.execute(
                directory, through_stage="baseline", executor=self.successful_executor
            ),
            6,
        )
        partial = report_campaign(directory)

        self.assertEqual(
            partial["stages"], dict(baseline=dict(success=6), scaling=dict(pending=6))
        )
        self.assertFalse(partial["complete"])
        self.assertEqual(
            self.execute(
                directory, through_stage="baseline", executor=self.successful_executor
            ),
            0,
        )
        self.assertEqual(
            self.execute(
                directory, through_stage="scaling", executor=self.successful_executor
            ),
            6,
        )
        self.assertTrue(report_campaign(directory)["complete"])
        self.assertEqual(len(self.calls), 12)
        from spark_llm_summarization.experiments.export_data import collect_export_data

        _, exported = collect_export_data(directory)

        self.assertEqual(
            {row["campaign_stage"] for row in exported["runs"]}, {"baseline", "scaling"}
        )

    def test_later_stage_requires_valid_prior_results_and_explicit_retry_can_recover(
        self,
    ):
        for corruption in ("failed", "excluded", "unfinished", "invalid"):
            directory, plan = self.freeze(
                repetitions=1,
                conditions=self.staged_conditions(),
                stage_order=["baseline", "scaling"],
                name="blocked-stage-" + corruption,
            )
            self.execute(
                directory, through_stage="baseline", executor=self.successful_executor
            )
            identifier = plan["order"][0]["run_id"]
            attempt = attempts_for(directory, identifier)[0]

            if corruption == "failed":
                (attempt / "status.json").write_bytes(json_bytes(dict(success=False)))
            elif corruption == "excluded":
                exclude_attempt(
                    directory,
                    identifier,
                    1,
                    rule="external_workload",
                    reason="Fixture external activity",
                )
            elif corruption == "unfinished":
                (attempt / "status.json").unlink()
            else:
                metrics = read_json(attempt / "result/metrics.json")
                metrics["complete_job_seconds"] = 0.001
                (attempt / "result/metrics.json").write_bytes(json_bytes(metrics))

            before = len(self.calls)
            with (
                self.subTest(corruption=corruption),
                self.assertRaisesRegex(RuntimeError, "earlier run"),
            ):
                self.execute(
                    directory,
                    through_stage="scaling",
                    executor=self.successful_executor,
                )

            self.assertEqual(len(self.calls), before)
            self.assertEqual(
                self.execute(
                    directory,
                    through_stage="scaling",
                    retry_incomplete=True,
                    executor=self.successful_executor,
                ),
                3,
            )
            self.assertTrue(report_campaign(directory)["complete"])

        with self.assertRaises(ValueError):
            self.execute(
                directory, through_stage="unknown", executor=self.successful_executor
            )

    def test_execution_resume_and_reports_use_each_policy_own_baseline(self):
        directory, plan = self.freeze()

        self.assertEqual(self.execute(directory, executor=self.successful_executor), 12)
        self.assertEqual(self.execute(directory, executor=self.successful_executor), 0)
        self.assertEqual(len(self.calls), 12)
        report = report_campaign(directory)

        self.assertTrue(report["complete"])
        self.assertEqual(report["attempt_states"], dict(success=12))

        for comparison in report["policy_comparisons"]:
            self.assertTrue(comparison["complete"])
            self.assertEqual(comparison["seconds_saved"]["n"], 3)

        for series in report["strong_scaling"]:
            member = next(
                c for c in plan["conditions"] if c["id"] in series["condition_ids"]
            )
            expected = 1.5 if member["policy"] == "equal_count" else 2.0

            self.assertEqual(series["by_gpu_count"]["2"]["speedup"]["median"], expected)
            self.assertEqual(
                series["by_gpu_count"]["2"]["efficiency"]["median"], expected / 2
            )

        self.assertTrue((directory / "reports/runs.csv").is_file())

    def test_failure_stops_execution_and_only_explicit_retry_adds_attempt(self):
        directory, plan = self.freeze(repetitions=1)

        self.assertEqual(self.execute(directory, executor=lambda *a, **k: 7), 1)
        failed_id = plan["order"][0]["run_id"]
        original = attempts_for(directory, failed_id)[0]
        before = (original / "status.json").read_bytes()
        self.execute(directory, executor=self.successful_executor)

        self.assertEqual(len(attempts_for(directory, failed_id)), 1)
        self.assertFalse(report_campaign(directory)["complete"])
        self.execute(
            directory, retry_incomplete=True, executor=self.successful_executor
        )

        self.assertEqual(len(attempts_for(directory, failed_id)), 2)
        self.assertEqual((original / "status.json").read_bytes(), before)
        report = report_campaign(directory)

        self.assertTrue(report["complete"])
        self.assertEqual(report["attempt_states"], dict(failed=1, success=4))
        request = read_json(attempts_for(directory, failed_id)[-1] / "request.json")

        self.assertTrue(request["retried_outside_original_order"])
        self.assertNotIn("previous_attempt_revalidation_failure", request)

    def test_exclusion_is_predeclared_retained_and_does_not_supply_a_repetition(self):
        directory, plan = self.freeze(repetitions=1)
        self.execute(directory, executor=self.successful_executor)
        identifier = plan["order"][0]["run_id"]

        with self.assertRaises(ValueError):
            exclude_attempt(directory, identifier, 1, rule="undeclared", reason="test")

        exclude_attempt(
            directory,
            identifier,
            1,
            rule="external_workload",
            reason="Fixture: unrelated activity observed",
        )

        self.assertFalse(report_campaign(directory)["complete"])
        self.assertEqual(self.execute(directory, executor=self.successful_executor), 0)
        self.assertEqual(
            self.execute(
                directory, retry_incomplete=True, executor=self.successful_executor
            ),
            1,
        )
        report = report_campaign(directory)

        self.assertTrue(report["complete"])
        self.assertEqual(report["attempt_states"], dict(excluded=1, success=4))

    def test_concurrent_campaign_runner_is_rejected_and_interrupt_is_retained(self):
        directory, plan = self.freeze(repetitions=1)

        with campaign_lock(directory), self.assertRaises(RuntimeError):
            self.execute(directory, executor=self.successful_executor)

        def interrupt(*args, **kwargs):
            raise KeyboardInterrupt

        with self.assertRaises(KeyboardInterrupt):
            self.execute(directory, executor=interrupt)

        attempt = attempts_for(directory, plan["order"][0]["run_id"])[0]

        self.assertEqual(attempt_state(attempt), "interrupted")
        self.assertEqual(
            read_json(attempt / "status.json")["error"], "KeyboardInterrupt"
        )
        unfinished = (
            directory / "attempts" / plan["order"][1]["run_id"] / "attempt-0001"
        )
        unfinished.mkdir(parents=True)

        self.assertEqual(attempt_state(unfinished), "unfinished")
        self.assertEqual(report_campaign(directory)["run_states"]["unfinished"], 1)

    def test_bounded_run_keeps_unexecuted_order_and_missing_baselines_explicit(self):
        directory, plan = self.freeze()

        self.assertEqual(
            self.execute(directory, executor=self.successful_executor, max_runs=1), 1
        )
        self.assertEqual(read_json(directory / "plan.json")["order"], plan["order"])
        report = report_campaign(directory)

        self.assertEqual(report["run_states"], dict(success=1, pending=11))
        self.assertFalse(report["complete"])
        self.assertTrue(
            all(not group["complete"] for group in report["policy_comparisons"])
        )


if __name__ == "__main__":
    unittest.main()
