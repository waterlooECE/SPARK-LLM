"""Reviewed unavailable conditions preserve evidence and block dependent stages."""

from copy import deepcopy
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import shlex
import shutil
import subprocess
import unittest
from unittest.mock import patch

from spark_llm_summarization.artifacts import file_sha256, read_json, write_new
from spark_llm_summarization.experiments.analysis import summarize_campaign
from spark_llm_summarization.experiments.runner import load_campaign, run_campaign
from spark_llm_summarization.experiments.study import run_study
from spark_llm_summarization.experiments.study_remote import (
    deferred_runs,
    read_deferrals,
    require_prior_runs,
    verified_controller,
)
from tests.fixtures.campaigns import CampaignFixture
from tests.unit.test_study_controller import LocalTransport


class StudyDeferralTests(CampaignFixture, unittest.TestCase):
    def setUp(self):
        super().setUp()
        conditions = [
            dict(
                id=policy,
                manifest=str(self.evaluation),
                gpu_workers=1,
                partitions=3,
                partition_policy=policy,
            )
            for policy in ("equal_count", "token_balanced")
        ]
        campaign, self.plan = self.freeze(
            purpose="benchmark", name="supporting", conditions=conditions
        )
        self.local = self.root / "local"
        self.remote = self.root / "remote"
        for root in (self.local, self.remote):
            shutil.copytree(campaign, root / campaign.name)

        self.transport = LocalTransport(self.remote, self.successful_executor)

    def execute_study(self, deferrals=None, retry_runs=()):
        def report(study, campaign, *, full_audit=False):
            directory = Path(study) / campaign
            return dict(
                plan=load_campaign(directory), report=summarize_campaign(directory)
            )

        with (
            patch(
                "spark_llm_summarization.experiments.study.frozen_report",
                side_effect=report,
            ),
            redirect_stdout(io.StringIO()),
        ):
            run_study(
                self.local,
                self.transport,
                campaigns=["supporting"],
                deferrals=deferrals,
                retry_runs=retry_runs,
            )

    def fail_second_run(self):
        def execute(command, **kwargs):
            if len(self.calls) == 1:
                return 7

            return self.successful_executor(command, **kwargs)

        self.transport.executor = execute
        with self.assertRaisesRegex(RuntimeError, "evidence saved locally"):
            self.execute_study()

        self.transport.executor = self.successful_executor
        return self.plan["order"][1]

    def review(self, failed):
        directory = self.root / "review"
        directory.mkdir()
        (directory / "evidence").mkdir()
        evidence = directory / "evidence/capacity.json"
        evidence.write_text('{"success":false,"error":"fixture OOM"}\n')
        path = directory / "review.json"
        write_new(
            path,
            dict(
                format_version=1,
                campaign_id=self.plan["campaign_id"],
                conditions=[
                    dict(
                        condition_id=failed["condition_id"],
                        reason="A separate capacity check reproduced the allocation failure.",
                    )
                ],
                evidence=[
                    dict(path="evidence/capacity.json", sha256=file_sha256(evidence))
                ],
            ),
        )
        return path

    def test_continuation_keeps_frozen_work_and_missing_comparisons(self):
        failed = self.fail_second_run()
        review = self.review(failed)
        campaign = self.local / "supporting"
        protected = {
            path: path.read_bytes()
            for path in campaign.rglob("*")
            if path.is_file() and path.name != ".runner.lock"
        }
        first = self.plan["order"][0]
        original_time = summarize_campaign(campaign)["runs"][0]["complete_job_seconds"]

        self.execute_study(review)

        for path, original in protected.items():
            if "reports" not in path.relative_to(campaign).parts:
                self.assertEqual(path.read_bytes(), original)

        report = summarize_campaign(campaign)
        self.assertFalse(report["complete"])
        self.assertEqual(report["run_states"], dict(success=3, failed=1, pending=2))
        self.assertFalse(report["policy_comparisons"][0]["complete"])
        self.assertEqual(report["policy_comparisons"][0]["repetitions"], [])
        self.assertEqual(report["runs"][0]["complete_job_seconds"], original_time)
        self.assertEqual(len(self.calls), 3)
        self.assertEqual(len(self.transport.submissions), 4)
        status = read_json(self.local / "status.json")
        self.assertEqual(status["state"], "study_incomplete")
        self.assertEqual(status["accepted_and_locally_verified"], 3)
        self.assertEqual(status["selected_run_target"], 3)
        self.assertEqual(len(status["deferred_run_ids"]), 3)
        self.assertFalse(status["campaign_complete"])
        self.assertIn("-checkpoint-", status["stage_bundle"])

        for run in self.plan["order"]:
            attempts = campaign / "attempts" / run["run_id"]
            if run["condition_id"] == failed["condition_id"]:
                self.assertEqual(attempts.exists(), run == failed)
            elif run != first:
                request = read_json(attempts / "attempt-0001/request.json")
                self.assertEqual(len(request["continuation"]["deferred_run_ids"]), 3)
                self.assertIn(
                    str(self.remote / "supporting/source"), request["command"][1]
                )

        self.execute_study(review)

        self.assertEqual(len(self.calls), 3)
        self.assertEqual(len(self.transport.submissions), 4)

    def test_evidence_changes_and_wrong_campaign_stop_before_submission(self):
        failed = self.fail_second_run()
        path = self.review(failed)
        review = read_json(path)
        review["campaign_id"] = "another-campaign"
        path.write_text(json.dumps(review))

        with self.assertRaisesRegex(ValueError, "does not match"):
            self.execute_study(path)

        review["campaign_id"] = self.plan["campaign_id"]
        path.write_text(json.dumps(review))
        (path.parent / "evidence/capacity.json").write_text("changed evidence")

        with self.assertRaisesRegex(ValueError, "checksum differs"):
            self.execute_study(path)

        self.assertEqual(len(self.transport.submissions), 2)

    def test_review_cannot_hide_unfinished_or_invalid_work_or_select_a_retry(self):
        failed = self.fail_second_run()
        path = self.review(failed)
        report = summarize_campaign(self.local / "supporting")
        review = read_deferrals(path)
        for state in ("unfinished", "invalid", "excluded"):
            changed = deepcopy(report)
            changed["runs"][1]["state"] = state
            with (
                self.subTest(state=state),
                self.assertRaisesRegex(ValueError, "retained failure"),
            ):
                deferred_runs(self.plan, changed, review)

        with self.assertRaisesRegex(ValueError, "also be requested as a retry"):
            self.execute_study(path, retry_runs=[failed["run_id"]])

        self.assertEqual(len(self.transport.submissions), 2)

    def test_new_failure_stops_and_is_collected_without_retry(self):
        failed = self.fail_second_run()
        path = self.review(failed)
        self.transport.fail = True

        with self.assertRaisesRegex(RuntimeError, "evidence saved locally"):
            self.execute_study(path)

        self.assertEqual(len(self.transport.submissions), 3)
        self.assertEqual(
            summarize_campaign(self.local / "supporting")["run_states"]["failed"], 2
        )
        self.assertEqual(
            read_json(self.local / "status.json")["state"], "stopped_error"
        )

    def test_order_guard_and_targeted_runner_reject_unreviewed_skips(self):
        failed = self.fail_second_run()
        path = self.review(failed)
        report = summarize_campaign(self.remote / "supporting")
        deferred = deferred_runs(self.plan, report, read_deferrals(path))
        feasible = [
            run for run in self.plan["order"][2:] if run["run_id"] not in deferred
        ]

        with self.assertRaisesRegex(ValueError, "Cannot submit a deferred"):
            require_prior_runs(self.plan, report, failed, deferred)

        with self.assertRaisesRegex(ValueError, "earlier frozen condition"):
            require_prior_runs(self.plan, report, feasible[-1], deferred)

        with self.assertRaisesRegex(ValueError, "both a run ID"):
            run_campaign(self.remote / "supporting", run_id=feasible[0]["run_id"])

        self.assertEqual(len(self.transport.submissions), 2)

    def test_changed_controller_source_is_rejected(self):
        failed = self.fail_second_run()
        path = self.review(failed)
        description = self.transport.prepare_continuation(
            self.local, path, "supporting"
        )
        checksum = description["controller_sha256"]
        payload = verified_controller(self.remote, checksum)
        script = payload / "source/scripts/run_experiments.py"
        script.write_text(script.read_text() + "\npass\n")

        with self.assertRaises(ValueError):
            verified_controller(self.remote, checksum)

    def test_preview_keeps_review_paths_with_spaces_for_legacy_and_shared_settings(
        self,
    ):
        failed = self.fail_second_run()
        path = self.review(failed)
        directory = self.local / "review with spaces"
        path.parent.rename(directory)
        path = directory / path.name
        settings = self.root / "study.env"
        values = dict(
            SERVER="test@host",
            REMOTE_STUDY=str(self.remote),
            REMOTE_PYTHON="/unused/python",
            LOCAL_STUDY=str(self.local),
            STUDY_CAMPAIGNS="supporting",
            STUDY_DEFERRALS=str(path),
        )
        settings.write_text(
            "".join(f"{key}={shlex.quote(value)}\n" for key, value in values.items())
        )

        shared_command = [
            "make",
            "--no-print-directory",
            "preview-all",
            f"ENV_FILE={settings}",
            "STUDY=reviewed",
            f"STUDY_DIRECTORY={self.remote.name}",
            f"STUDY_LOCAL_DIRECTORY={self.local.name}",
            "STUDY_CAMPAIGNS=supporting",
        ]
        commands = [
            ["bash", "scripts/project.sh", "preview-all", str(settings)],
            [*shared_command, f"STUDY_DEFERRALS={path}"],
            [*shared_command, f"STUDY_DEFERRALS={path.relative_to(self.local)}"],
        ]

        for command in commands:
            with self.subTest(command=command):
                result = subprocess.run(
                    command,
                    text=True,
                    capture_output=True,
                    check=True,
                )

                preview = json.loads(result.stdout)
                self.assertEqual(len(preview), 1)
                self.assertEqual(preview[0]["target"], 6)
                self.assertEqual(preview[0]["pending_selected"], 2)
                self.assertEqual(len(preview[0]["deferred_run_ids"]), 3)

        self.assertEqual(len(self.transport.submissions), 2)

    def test_review_retains_successful_repetitions_and_rejects_undeclared_work(self):
        failed = self.fail_second_run()
        path = self.review(failed)
        review = read_deferrals(path)
        report = summarize_campaign(self.local / "supporting")
        other = next(
            run
            for run in report["runs"]
            if run["condition_id"] == failed["condition_id"]
            and run["state"] == "pending"
        )
        other["state"] = "success"

        deferred = deferred_runs(self.plan, report, review)

        self.assertNotIn(other["run_id"], deferred)
        self.assertIn(failed["run_id"], deferred)
        review["conditions"][0]["condition_id"] = "unknown"
        with self.assertRaisesRegex(ValueError, "unknown condition"):
            deferred_runs(self.plan, report, review)

    def test_deferrals_do_not_allow_starting_a_dependent_stage(self):
        staged = [
            dict(
                id=policy,
                manifest=str(self.evaluation),
                gpu_workers=1,
                partitions=3,
                partition_policy=policy,
                stage="baseline",
            )
            for policy in ("equal_count", "token_balanced")
        ]
        staged.append(
            dict(
                id="later",
                manifest=str(self.evaluation),
                gpu_workers=1,
                partitions=6,
                partition_policy="equal_count",
                stage="later",
            )
        )
        campaign, self.plan = self.freeze(
            purpose="benchmark",
            name="staged",
            conditions=staged,
            stage_order=["baseline", "later"],
        )
        for root in (self.local, self.remote):
            shutil.rmtree(root / "supporting")
            shutil.copytree(campaign, root / "supporting")

        failed = self.fail_second_run()
        path = self.review(failed)
        self.execute_study(path)

        report = summarize_campaign(self.local / "supporting")
        self.assertEqual(report["stages"]["later"], dict(pending=3))
        later = next(run for run in self.plan["order"] if run["stage"] == "later")
        with self.assertRaisesRegex(RuntimeError, "earlier run"):
            run_campaign(
                self.remote / "supporting",
                run_id=later["run_id"],
                deferrals=path,
                executor=self.successful_executor,
            )
