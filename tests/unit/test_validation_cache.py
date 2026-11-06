"""Checksum-bound reuse, frozen-source compatibility and completion audits."""

import json
import os
import subprocess
import sys
import unittest
from unittest.mock import patch

from spark_llm_summarization.artifacts import file_sha256, json_bytes, read_json
from spark_llm_summarization.experiments import runner
from spark_llm_summarization.experiments.analysis import summarize_campaign
from spark_llm_summarization.experiments.bundles import result_file_signatures
from spark_llm_summarization.experiments.study import frozen_report
from spark_llm_summarization.experiments.study_remote import validation_command
from spark_llm_summarization.experiments.validation_cache import cached_validation
from tests.fixtures.campaigns import CampaignFixture


class ValidationCacheTests(CampaignFixture, unittest.TestCase):
    def completed_campaign(self, name="campaign"):
        campaign, plan = self.freeze(repetitions=1, name=name)
        self.execute(campaign, executor=self.successful_executor)
        return campaign, plan

    def context(self, campaign, *, full_audit=False, implementation="test-validator"):
        return cached_validation(
            campaign,
            self.root / "validation" / campaign.name,
            implementation_sha256=implementation,
            full_audit=full_audit,
        )

    def test_reuse_preserves_report_and_original_campaign_bytes(self):
        campaign, _ = self.completed_campaign()
        original = {
            name: file_sha256(campaign / name)
            for name in result_file_signatures(campaign)
        }
        uncached = summarize_campaign(campaign)

        with self.context(campaign) as first:
            rebuilt = summarize_campaign(campaign)

        with self.context(campaign) as second:
            reused = summarize_campaign(campaign)

        self.assertEqual(uncached, rebuilt)
        self.assertEqual(uncached, reused)
        self.assertEqual(first.statistics["full_validations"], 4)
        self.assertEqual(first.statistics["cache_hits"], 0)
        self.assertEqual(second.statistics["full_validations"], 0)
        self.assertEqual(second.statistics["cache_hits"], 4)
        self.assertEqual(
            original,
            {
                name: file_sha256(campaign / name)
                for name in result_file_signatures(campaign)
            },
        )

    def test_new_attempt_is_fully_validated_while_prior_attempts_are_reused(self):
        campaign, _ = self.freeze(repetitions=1)
        self.execute(campaign, executor=self.successful_executor, max_runs=1)
        with self.context(campaign):
            summarize_campaign(campaign)

        with self.context(campaign) as validation:
            self.execute(campaign, executor=self.successful_executor, max_runs=1)
            report = summarize_campaign(campaign)

        self.assertEqual(report["run_states"], dict(success=2, pending=2))
        self.assertEqual(validation.statistics["full_validations"], 2)
        self.assertEqual(validation.statistics["cache_hits"], 1)

    def test_changed_evidence_cannot_reuse_an_earlier_acceptance(self):
        for corruption in ("metrics", "quality", "raw_calls", "failure", "missing"):
            with self.subTest(corruption=corruption):
                campaign, plan = self.completed_campaign(corruption)
                with self.context(campaign):
                    summarize_campaign(campaign)

                result = (
                    campaign
                    / "attempts"
                    / plan["order"][0]["run_id"]
                    / "attempt-0001/result"
                )
                if corruption in {"metrics", "quality"}:
                    path = result / f"{corruption}.json"
                    data = read_json(path)
                    if corruption == "metrics":
                        data["complete_job_seconds"] += 1
                    else:
                        data["mean"]["fmeasure"] = 0.123456
                    path.write_bytes(json_bytes(data))
                elif corruption == "raw_calls":
                    for path in (result / "raw/traces").glob("*.jsonl"):
                        events = [
                            json.loads(line) for line in path.read_text().splitlines()
                        ]
                        path.write_text(
                            "".join(
                                json.dumps(event) + "\n"
                                for event in events
                                if event["event"] != "call_completed"
                            )
                        )
                elif corruption == "failure":
                    (result / "failure.json").write_text("{}\n")
                else:
                    (result / "accepted.json").unlink()

                with self.context(campaign) as validation:
                    report = summarize_campaign(campaign)

                self.assertEqual(report["run_states"], dict(invalid=1, success=3))
                self.assertEqual(validation.statistics["full_validations"], 1)
                self.assertEqual(validation.statistics["cache_hits"], 3)

    def test_hashes_detect_same_size_changes_with_the_original_modification_time(self):
        campaign, plan = self.completed_campaign()
        with self.context(campaign):
            summarize_campaign(campaign)

        attempt = campaign / "attempts" / plan["order"][0]["run_id"] / "attempt-0001"
        log = attempt / "driver.log"
        before = log.stat()
        contents = log.read_bytes()
        log.write_bytes(b"X" + contents[1:])
        os.utime(log, ns=(before.st_atime_ns, before.st_mtime_ns))

        with self.context(campaign) as validation:
            report = summarize_campaign(campaign)

        self.assertTrue(report["complete"])
        self.assertEqual(log.stat().st_size, before.st_size)
        self.assertEqual(validation.statistics["full_validations"], 1)
        self.assertEqual(validation.statistics["cache_hits"], 3)

    def test_missing_or_malformed_receipts_require_full_validation(self):
        campaign, _ = self.completed_campaign()
        with self.context(campaign) as validation:
            summarize_campaign(campaign)

        receipts = sorted(validation.directory.glob("*.json"))
        receipts = [path for path in receipts if path.name != "last-operation.json"]
        receipts[0].unlink()
        receipts[1].write_text("{incomplete")

        with self.context(campaign) as checked:
            report = summarize_campaign(campaign)

        self.assertTrue(report["complete"])
        self.assertEqual(checked.statistics["full_validations"], 2)
        self.assertEqual(checked.statistics["cache_hits"], 2)

    def test_changed_validator_identity_and_full_audit_bypass_warm_receipts(self):
        campaign, _ = self.completed_campaign()
        with self.context(campaign):
            summarize_campaign(campaign)

        with self.context(campaign, implementation="new-validator") as changed:
            summarize_campaign(campaign)

        with self.context(
            campaign, implementation="new-validator", full_audit=True
        ) as audited:
            report = summarize_campaign(campaign)

        self.assertTrue(report["complete"])
        for checked in (changed, audited):
            self.assertEqual(checked.statistics["full_validations"], 4)
            self.assertEqual(checked.statistics["cache_hits"], 0)

    def test_changed_plan_requires_new_validation_receipts(self):
        campaign, plan = self.completed_campaign()
        with self.context(campaign):
            summarize_campaign(campaign)

        plan["created_utc"] = "different frozen plan metadata"
        (campaign / "plan.json").write_bytes(json_bytes(plan))
        (campaign / "plan.sha256").write_text(
            file_sha256(campaign / "plan.json") + "\n"
        )

        with self.context(campaign) as checked:
            report = summarize_campaign(campaign)

        self.assertTrue(report["complete"])
        self.assertEqual(checked.statistics["full_validations"], 4)
        self.assertEqual(checked.statistics["cache_hits"], 0)

    def test_different_loaded_validators_keep_separate_receipts(self):
        campaign, _ = self.completed_campaign()
        with patch(
            "spark_llm_summarization.experiments.validation_cache._validator_sources",
            return_value={"runner.py": "first frozen validator"},
        ):
            with self.context(campaign):
                summarize_campaign(campaign)

        with patch(
            "spark_llm_summarization.experiments.validation_cache._validator_sources",
            return_value={"runner.py": "reviewed continuation validator"},
        ):
            with self.context(campaign) as changed:
                summarize_campaign(campaign)

        with patch(
            "spark_llm_summarization.experiments.validation_cache._validator_sources",
            return_value={"runner.py": "first frozen validator"},
        ):
            with self.context(campaign) as original:
                report = summarize_campaign(campaign)

        self.assertTrue(report["complete"])
        self.assertEqual(changed.statistics["full_validations"], 4)
        self.assertEqual(original.statistics["cache_hits"], 4)
        self.assertEqual(original.statistics["full_validations"], 0)

    def test_unwritable_receipts_do_not_invalidate_fully_checked_results(self):
        campaign, _ = self.completed_campaign()
        with patch(
            "spark_llm_summarization.experiments.validation_cache._write_record",
            side_effect=PermissionError("cache is unavailable"),
        ):
            with self.context(campaign) as checked:
                report = summarize_campaign(campaign)

        self.assertTrue(report["complete"])
        self.assertEqual(checked.statistics["full_validations"], 4)
        self.assertEqual(checked.statistics["cache_hits"], 0)
        self.assertEqual(checked.statistics["receipt_write_failures"], 5)

    def test_retry_keeps_original_attempt_and_validates_the_new_attempt(self):
        campaign, plan = self.completed_campaign()
        with self.context(campaign):
            summarize_campaign(campaign)

        original = campaign / "attempts" / plan["order"][0]["run_id"] / "attempt-0001"
        metrics = original / "result/metrics.json"
        data = read_json(metrics)
        data["complete_job_seconds"] += 1
        metrics.write_bytes(json_bytes(data))
        original_bytes = metrics.read_bytes()
        self.execute(campaign, executor=self.successful_executor, retry_incomplete=True)

        with self.context(campaign) as checked:
            report = summarize_campaign(campaign)

        self.assertTrue(report["complete"])
        self.assertEqual(report["attempt_states"], dict(success=5))
        self.assertEqual(checked.statistics["full_validations"], 1)
        self.assertEqual(checked.statistics["cache_hits"], 3)
        self.assertEqual(metrics.read_bytes(), original_bytes)
        retried = next(
            run for run in report["runs"] if run["run_id"] == plan["order"][0]["run_id"]
        )
        self.assertEqual(retried["attempt_count"], 2)

    def test_direct_analysis_still_performs_full_validation(self):
        campaign, _ = self.completed_campaign()
        with self.context(campaign):
            summarize_campaign(campaign)

        with patch(
            "spark_llm_summarization.experiments.analysis.validate_attempt",
            wraps=runner.validate_attempt,
        ) as validator:
            report = summarize_campaign(campaign)

        self.assertTrue(report["complete"])
        self.assertEqual(validator.call_count, 4)

    def test_frozen_source_changes_are_rejected_before_using_receipts(self):
        campaign, plan = self.completed_campaign()
        with self.context(campaign):
            summarize_campaign(campaign)

        source = next(name for name in plan["files"] if name.endswith(".py"))
        with (campaign / source).open("a") as stream:
            stream.write("\n")

        with self.context(campaign):
            with self.assertRaisesRegex(ValueError, "Frozen source/input changed"):
                summarize_campaign(campaign)

    def test_failed_and_interrupted_states_do_not_reuse_successful_records(self):
        campaign, plan = self.completed_campaign()
        with self.context(campaign):
            summarize_campaign(campaign)

        attempts = [
            campaign / "attempts" / run["run_id"] / "attempt-0001"
            for run in plan["order"][:2]
        ]
        for attempt, interrupted in zip(attempts, [False, True]):
            status = read_json(attempt / "status.json")
            status.update(success=False, interrupted=interrupted)
            (attempt / "status.json").write_bytes(json_bytes(status))

        with self.context(campaign) as validation:
            report = summarize_campaign(campaign)

        self.assertEqual(report["run_states"], dict(failed=1, interrupted=1, success=2))
        self.assertEqual(validation.statistics["cache_hits"], 2)

    def test_files_changed_during_validation_do_not_receive_a_receipt(self):
        campaign, plan = self.completed_campaign()
        original = runner.validate_attempt
        target = (
            campaign / "attempts" / plan["order"][0]["run_id"] / "attempt-0001"
        ).resolve()

        def changed_during_validation(directory, frozen, condition, attempt):
            metrics = original(directory, frozen, condition, attempt)
            if attempt == target:
                with (attempt / "driver.log").open("a") as stream:
                    stream.write("changed during validation\n")
            return metrics

        with patch.object(runner, "validate_attempt", changed_during_validation):
            with self.context(campaign) as validation:
                report = summarize_campaign(campaign)

        invalid = next(run for run in report["runs"] if run["state"] == "invalid")
        self.assertIn("changed during full validation", invalid["error"])
        receipts = list(validation.directory.glob("*.json"))
        self.assertEqual(len(receipts), 4)

    def test_frozen_report_works_without_a_cache_module_in_the_retained_package(self):
        campaign, plan = self.freeze(repetitions=1)
        relative = "source/src/spark_llm_summarization/experiments/validation_cache.py"
        (campaign / relative).unlink()
        plan["files"].pop(relative)
        (campaign / "plan.json").write_bytes(json_bytes(plan))
        (campaign / "plan.sha256").write_text(
            file_sha256(campaign / "plan.json") + "\n"
        )
        self.execute(campaign, executor=self.successful_executor)

        first = frozen_report(self.root, campaign.name)
        second = frozen_report(self.root, campaign.name)
        statistics = read_json(
            self.root
            / "control/validation-cache"
            / campaign.name
            / "last-operation.json"
        )

        self.assertEqual(first, second)
        self.assertTrue(second["report"]["complete"])
        self.assertEqual(statistics["cache_hits"], 4)
        self.assertEqual(statistics["full_validations"], 0)

        audited = frozen_report(self.root, campaign.name, full_audit=True)
        statistics = read_json(
            self.root
            / "control/validation-cache"
            / campaign.name
            / "last-operation.json"
        )
        self.assertEqual(second, audited)
        self.assertEqual(statistics["cache_hits"], 0)
        self.assertEqual(statistics["full_validations"], 4)

    def test_original_cli_can_reuse_validation_without_rewriting_its_source(self):
        campaign, _ = self.completed_campaign()
        script = campaign / "source/scripts/run_experiments.py"
        before = file_sha256(script)
        environment = dict(os.environ, PYTHONPATH=str(campaign / "source/src"))

        for action in ("report", "run"):
            arguments = [sys.executable, str(script), action, str(campaign)]
            if action == "run":
                arguments.extend(["--max-runs", "1"])

            command = validation_command(arguments, self.root, campaign)
            completed = subprocess.run(
                command, env=environment, text=True, capture_output=True, check=True
            )
            self.assertTrue(json.loads(completed.stdout)["complete"])

        statistics = read_json(
            self.root
            / "control/validation-cache"
            / campaign.name
            / "last-operation.json"
        )
        self.assertEqual(statistics["cache_hits"], 4)
        self.assertEqual(statistics["full_validations"], 0)
        self.assertEqual(file_sha256(script), before)


if __name__ == "__main__":
    unittest.main()
