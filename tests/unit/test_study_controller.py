"""Sequential stages, verified checkpoints and interruption recovery on CPU."""

import io
import json
import shutil
import subprocess
import threading
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from spark_llm_summarization.artifacts import file_sha256, fingerprint, read_json
from spark_llm_summarization.experiments.analysis import (
    report_campaign,
    summarize_campaign,
)
from spark_llm_summarization.experiments.bundles import create_bundle, extract_bundle
from spark_llm_summarization.experiments.runner import load_campaign
from spark_llm_summarization.experiments.study import (
    StudySSH,
    build_continuation,
    frozen_report,
    run_study,
    stage_sequence,
)
from spark_llm_summarization.experiments.study_remote import (
    deferred_runs,
    read_deferrals,
    require_prior_runs,
    run_attempt,
    verified_controller,
)
from tests.fixtures.campaigns import CampaignFixture
from tests.fixtures.cloud_backup import LocalCloud


class LocalTransport:
    """Exercise the checkpoint protocol with real archives and a fake executor."""

    def __init__(self, root, executor):
        self.root = root
        self.executor = executor
        self.submissions = []
        self.corrupt_copy = False
        self.fail = False

    def require_idle(self, config):
        self.submissions.append(
            (config["execution"]["gpu_workers"], config["batching"]["chunk_width"])
        )
        return [dict(host="test-worker", gpu_applications="")]

    def copy(self, source, destination):
        shutil.copyfile(source, destination)
        if self.corrupt_copy and source.endswith("-reports.tar.gz"):
            with Path(destination).open("ab") as stream:
                stream.write(b"corrupted copy")

    def prepare_continuation(self, study, review_path, campaign):
        description = build_continuation(study, review_path)
        directory = (
            self.root / "control" / ("continuation-" + description["controller_sha256"])
        )
        directory.mkdir(parents=True)
        archive = directory / "controller.tar.gz"
        shutil.copyfile(description["archive"], archive)
        shutil.copyfile(description["archive"] + ".sha256", str(archive) + ".sha256")
        extract_bundle(archive, directory / "payload")
        return description

    def request(self, operation, campaign, **fields):
        directory = self.root / campaign
        plan = load_campaign(directory)
        if operation == "report":
            return dict(plan=plan, report=summarize_campaign(directory))

        deferred = set()
        if fields.get("controller_sha256"):
            payload = verified_controller(self.root, fields["controller_sha256"])
            deferred = deferred_runs(
                plan,
                summarize_campaign(directory),
                read_deferrals(payload / "review.json"),
            )

        if operation in {"bundle", "checkpoint"}:
            stage = fields["stage"] or "evaluation"
            ending = "complete"
            if operation == "checkpoint":
                ending = "checkpoint-" + fields["controller_sha256"][:16]

            archive = self.root / "bundles" / f"{campaign}-{stage}-{ending}.tar.gz"
            create_bundle(directory, archive)
            return dict(path=str(archive), sha256=file_sha256(archive))

        run = next(run for run in plan["order"] if run["run_id"] == fields["run_id"])
        require_prior_runs(plan, summarize_campaign(directory), run, deferred)
        real_subprocess_run = subprocess.run

        def execute(arguments, **kwargs):
            if arguments[0] == "rclone":
                return real_subprocess_run(arguments, **kwargs)

            stage = fields.get("stage")
            run = next(
                run for run in plan["order"] if run["run_id"] == fields["run_id"]
            )
            stage = run.get("stage", stage)
            executor = (lambda *args, **kwargs: 7) if self.fail else self.executor
            from spark_llm_summarization.experiments.runner import run_campaign

            with redirect_stdout(io.StringIO()):
                run_campaign(
                    directory,
                    max_runs=1,
                    through_stage=stage,
                    executor=executor,
                    retry_incomplete="--retry-incomplete" in arguments,
                    run_id=fields["run_id"] if "--deferrals" in arguments else None,
                    deferrals=arguments[arguments.index("--deferrals") + 1]
                    if "--deferrals" in arguments
                    else None,
                )
            report_campaign(directory)
            return SimpleNamespace(returncode=1 if self.fail else 0)

        with patch(
            "spark_llm_summarization.experiments.study_remote.subprocess.run",
            side_effect=execute,
        ):
            return run_attempt(
                self.root, directory, plan, dict(campaign=campaign, **fields)
            )


class StudySSHRequestTests(unittest.TestCase):
    def test_attempt_waits_for_completion_while_metadata_remains_bounded(self):
        connection = StudySSH("user@host", "/study", "/driver/python")

        for operation, expected_timeout in (("attempt", None), ("report", 3600)):
            with (
                self.subTest(operation=operation),
                patch(
                    "spark_llm_summarization.experiments.study.subprocess.run",
                    return_value=SimpleNamespace(returncode=0, stdout='{"ok":true}'),
                ) as execute,
            ):
                result = connection.request(operation, "principal")

                self.assertTrue(result["ok"])
                self.assertEqual(execute.call_args.kwargs["timeout"], expected_timeout)
                command = execute.call_args.args[0]
                self.assertIn("ServerAliveInterval=30", command)
                self.assertIn("ServerAliveCountMax=3", command)

    def test_failed_attempt_preserves_remote_error_and_diagnostic_limit(self):
        connection = StudySSH("user@host", "/study", "/driver/python")
        diagnostics = "unretained prefix" + "x" * 3000

        with patch(
            "spark_llm_summarization.experiments.study.subprocess.run",
            return_value=SimpleNamespace(returncode=1, stderr=diagnostics),
        ):
            with self.assertRaises(RuntimeError) as failure:
                connection.request("attempt", "principal")

        self.assertEqual(
            str(failure.exception), "Study operation attempt failed: " + "x" * 3000
        )


class StudyControllerTests(CampaignFixture, unittest.TestCase):
    def setUp(self):
        super().setUp()
        principal_conditions = [
            dict(
                id=f"stage-{workers}",
                manifest=str(self.evaluation),
                gpu_workers=workers,
                partition_policy="equal_count",
                stage=f"stage-{workers}",
            )
            for workers in (1, 2)
        ]
        self.freeze(
            purpose="benchmark",
            name="principal",
            conditions=principal_conditions,
            stage_order=["stage-1", "stage-2"],
        )
        self.freeze(
            purpose="benchmark",
            name="natural",
            conditions=[
                dict(
                    id="natural",
                    manifest=str(self.evaluation),
                    gpu_workers=1,
                    partition_policy="equal_count",
                )
            ],
        )
        self.local, self.remote = self.root / "local study", self.root / "remote study"
        for root in (self.local, self.remote):
            root.mkdir()
            for name in ("principal", "natural"):
                shutil.copytree(self.root / name, root / name)

        self.transport = LocalTransport(self.remote, self.successful_executor)

    def execute_batch(
        self,
        *,
        campaigns=("principal", "natural"),
        retry_runs=(),
        max_hours=None,
        backup=None,
    ):
        def report(study, campaign, *, full_audit=False):
            directory = Path(study) / campaign
            return dict(
                plan=load_campaign(directory), report=summarize_campaign(directory)
            )

        with patch(
            "spark_llm_summarization.experiments.study.frozen_report",
            side_effect=report,
        ):
            with redirect_stdout(io.StringIO()):
                run_study(
                    self.local,
                    self.transport,
                    campaigns=campaigns,
                    retry_runs=retry_runs,
                    max_hours=max_hours,
                    backup=backup,
                )

    def test_failed_backup_blocks_next_job_and_resume_does_not_repeat_gpu_work(self):
        from spark_llm_summarization.experiments.result_backup import BackupError

        uploaded = []

        def checkpoint(campaign, run, proof):
            self.assertTrue(proof.is_file())
            uploaded.append(run["run_id"])
            if len(uploaded) == 1:
                raise BackupError("upload interrupted")

            return dict(destination="cloud:study/" + run["run_id"])

        backup = SimpleNamespace(
            frozen_inputs=lambda campaign: dict(destination="cloud:study/frozen"),
            checkpoint=checkpoint,
            stage=lambda *args: dict(destination="cloud:study/stage"),
        )
        with self.assertRaisesRegex(BackupError, "upload interrupted"):
            self.execute_batch(backup=backup)

        self.assertEqual(len(self.transport.submissions), 1)
        self.assertEqual(
            read_json(self.local / "status.json")["backup_state"], "failed"
        )

        self.execute_batch(backup=backup)

        self.assertEqual(uploaded[0], uploaded[1])
        self.assertEqual(len(self.transport.submissions), 9)
        self.assertEqual(
            len(list((self.remote / "principal/attempts").glob("*/attempt-*"))), 6
        )
        self.assertEqual(
            read_json(self.local / "status.json")["state"], "study_complete"
        )

    def test_cloud_checkpoints_retain_frozen_inputs_attempt_archives_and_audits(self):
        from spark_llm_summarization.experiments.result_backup import ResultBackup

        with patch(
            "spark_llm_summarization.experiments.result_backup.shutil.which",
            return_value="/tools/rclone",
        ):
            backup = ResultBackup(self.local, "uwaterloo:results")

        with patch.object(backup, "_rclone"):
            self.execute_batch(backup=backup)

        receipts = [read_json(path) for path in backup.control.glob("*.json")]
        runs = [record for record in receipts if record["kind"] == "run_checkpoint"]
        frozen = [record for record in receipts if record["kind"] == "frozen_campaign"]
        stages = [record for record in receipts if record["kind"] == "stage_checkpoint"]
        self.assertEqual(len(runs), 9)
        self.assertEqual(len(frozen), 2)
        self.assertEqual(len(stages), 3)
        maps = [record for record in receipts if record["kind"] == "experiment_run_map"]
        self.assertEqual(len(maps), 2)
        for record in runs:
            self.assertTrue(
                any(name.endswith("-verified.json") for name in record["files"])
            )
            self.assertTrue(
                any(name.endswith("-reports.tar.gz") for name in record["files"])
            )
            self.assertIn(
                record["frozen_inputs"], [item["destination"] for item in frozen]
            )

        for record in stages:
            self.assertTrue(record["complete"])
            self.assertTrue(any("-audit-" in name for name in record["files"]))

        restored = self.root / "restored cloud campaign"
        inputs = next(record for record in frozen if record["campaign"] == "principal")
        frozen_archive = next(
            name for name in inputs["files"] if name.endswith(".tar.gz")
        )
        extract_bundle(self.local / frozen_archive, restored)
        for record in runs:
            if record["campaign"] != "principal":
                continue

            proof_path = next(
                name for name in record["files"] if name.endswith("-verified.json")
            )
            proof = read_json(self.local / proof_path)
            output = (
                restored / "principal/attempts" / record["run_id"] / "attempt-0001"
            )
            extract_bundle(self.local / proof["attempt_archive"], output)

        self.assertEqual(
            summarize_campaign(restored / "principal"),
            summarize_campaign(self.local / "principal"),
        )

    def test_mapping_upload_failure_prevents_the_first_gpu_submission(self):
        from spark_llm_summarization.experiments.result_backup import BackupError

        backup = SimpleNamespace(frozen_inputs=lambda campaign: None)
        with patch.object(
            backup, "frozen_inputs", side_effect=BackupError("mapping verification failed")
        ):
            with self.assertRaisesRegex(BackupError, "mapping verification failed"):
                self.execute_batch(backup=backup)

        self.assertEqual(self.transport.submissions, [])

    @patch(
        "spark_llm_summarization.experiments.result_backup.shutil.which",
        return_value="/tools/rclone",
    )
    def test_archive_cleanup_preserves_continuation_raw_evidence_and_final_checks(
        self, _available
    ):
        from spark_llm_summarization.experiments.result_backup import ResultBackup
        from spark_llm_summarization.experiments.study_session import _verified_checkpoints

        cloud = LocalCloud(self.root / "cloud")
        backup = ResultBackup(self.local, "fixture:results", cleanup_archives=True)
        with patch.object(backup, "_rclone", side_effect=cloud):
            self.execute_batch(backup=backup)

        self.assertEqual(len(self.transport.submissions), 9)
        archives = list((self.local / "bundles").glob("*-attempt*.tar.gz"))
        self.assertEqual(archives, [])
        self.assertEqual(len(list((self.local / "control/archive-cache").glob("*.json"))), 18)
        self.assertEqual(len(list((self.local / "principal/attempts").glob("*/attempt-0001"))), 6)
        self.assertTrue(list((self.remote / "bundles").glob("*-attempt.tar.gz")))

        reports = _verified_checkpoints(self.local, ("principal", "natural"), complete=True)
        self.assertEqual(reports["principal"]["checkpoint_receipts"], 6)
        self.assertEqual(reports["natural"]["checkpoint_receipts"], 3)

        resumed = ResultBackup(self.local, "fixture:results", cleanup_archives=True)
        with patch.object(resumed, "_rclone", side_effect=cloud):
            self.execute_batch(backup=resumed)

        self.assertEqual(len(self.transport.submissions), 9)
        self.assertEqual(read_json(self.local / "status.json")["state"], "study_complete")

    @patch(
        "spark_llm_summarization.experiments.result_backup.shutil.which",
        return_value="/tools/rclone",
    )
    def test_background_upload_allows_next_job_and_drains_before_stage_completion(
        self, _available
    ):
        from spark_llm_summarization.experiments.result_backup import ResultBackup
        from spark_llm_summarization.experiments.upload_queue import UploadQueue

        cloud = LocalCloud(self.root / "cloud")
        started = threading.Event()
        release = threading.Event()
        admitted = []

        def transfer(operation, source, destination, *flags):
            if operation == "copy" and "/runs/" in str(destination) and not started.is_set():
                started.set()
                if not release.wait(5):
                    raise AssertionError("Next job did not proceed during the upload")
            return cloud(operation, source, destination, *flags)

        original_idle = self.transport.require_idle

        def require_idle(config):
            if len(self.transport.submissions) == 1:
                self.assertTrue(started.wait(3))
                admitted.append("second job admitted while first upload was pending")
                release.set()
            return original_idle(config)

        backup = ResultBackup(self.local, "fixture:background", cleanup_archives=True)
        queue = UploadQueue(
            backup, reserve_bytes=1, max_pending_bytes=1024**3,
            source_directory=self.remote,
        )
        with (
            patch.object(backup, "_rclone", side_effect=transfer),
            patch.object(self.transport, "require_idle", side_effect=require_idle),
        ):
            self.execute_batch(backup=queue)

        self.assertEqual(len(admitted), 1)
        self.assertEqual(len(self.transport.submissions), 9)
        status = read_json(self.local / "status.json")
        self.assertEqual(status["state"], "study_complete")
        self.assertEqual(status["upload_queue"]["pending_runs"], 0)
        self.assertEqual(status["upload_queue"]["completed_runs"], 9)

    @patch("spark_llm_summarization.experiments.result_backup.shutil.which", return_value="/tools/rclone")
    def test_deferred_outage_crosses_stages_and_preserves_original_report_snapshots(
        self, _available
    ):
        from spark_llm_summarization.experiments.result_backup import (
            BackupTransferError,
            ResultBackup,
        )
        from spark_llm_summarization.experiments.upload_queue import UploadQueue

        cloud = LocalCloud(self.root / "cloud")
        executing = [False]
        original_executor = self.transport.executor

        def execute(*args, **kwargs):
            executing[0] = True
            try:
                return original_executor(*args, **kwargs)
            finally:
                executing[0] = False

        def transfer(*arguments):
            self.assertFalse(executing[0], "Cloud I/O overlapped measured execution")
            if len(self.calls) < 9:
                raise BackupTransferError("DNS unavailable throughout measurements")
            return cloud(*arguments)

        backup = ResultBackup(self.local, "fixture:deferred")
        queue = UploadQueue(
            backup,
            reserve_bytes=1,
            max_pending_bytes=1,
            source_directory=self.remote,
            retry_seconds=0.01,
            background=False,
        )
        self.transport.executor = execute
        with patch.object(backup, "_rclone", side_effect=transfer):
            self.execute_batch(backup=queue)

        self.assertEqual(len(self.calls), 9)
        self.assertEqual(queue.status()["pending_operations"], 0)
        self.assertEqual(queue.status()["completed_runs"], 9)
        self.assertIsNone(queue.worker)
        self.assertEqual(
            read_json(self.local / "status.json")["state"], "study_complete"
        )
        stage = next(
            read_json(path)
            for path in (queue.directory / "requests").glob("*.json")
            if read_json(path)["payload"].get("metadata", {}).get("stage") == "stage-1"
        )
        acknowledgment = read_json(
            queue.directory
            / "completed"
            / (fingerprint(queue._identity(stage["payload"])) + ".json")
        )
        destination = (
            cloud.directory / acknowledgment["receipt"]["destination"].split(":", 1)[1]
        )
        report = read_json(destination / "principal/reports/summary.json")
        self.assertEqual(sum(run["state"] == "success" for run in report["runs"]), 3)
        self.assertEqual(sum(run["state"] == "pending" for run in report["runs"]), 3)

    @patch("spark_llm_summarization.experiments.result_backup.shutil.which", return_value="/tools/rclone")
    def test_deferred_restart_uploads_completed_jobs_without_repeating_them(
        self, _available
    ):
        from spark_llm_summarization.experiments.result_backup import (
            BackupTransferError,
            ResultBackup,
        )
        from spark_llm_summarization.experiments.upload_queue import UploadQueue

        backup = ResultBackup(self.local, "fixture:deferred-restart")
        queue = UploadQueue(
            backup,
            reserve_bytes=1,
            max_pending_bytes=1,
            source_directory=self.remote,
            retry_seconds=100,
            background=False,
        )
        with (
            patch.object(backup, "_rclone", side_effect=BackupTransferError("offline")),
            patch.object(
                queue,
                "drain",
                side_effect=KeyboardInterrupt("stop while awaiting backup"),
            ),
        ):
            with self.assertRaises(KeyboardInterrupt):
                self.execute_batch(backup=queue)
        self.assertEqual(len(self.calls), 9)
        self.assertGreater(queue.status()["pending_operations"], 9)
        self.assertEqual(
            len(list((self.remote / "principal/attempts").glob("*/attempt-*"))), 6
        )

        resumed_backup = ResultBackup(self.local, "fixture:deferred-restart")
        resumed = UploadQueue(
            resumed_backup,
            reserve_bytes=1,
            max_pending_bytes=1,
            source_directory=self.remote,
            background=False,
        )
        with patch.object(
            resumed_backup, "_rclone", side_effect=LocalCloud(self.root / "cloud")
        ):
            self.execute_batch(backup=resumed)
        self.assertEqual(len(self.calls), 9)
        self.assertEqual(resumed.status()["pending_operations"], 0)
        self.assertEqual(resumed.status()["completed_runs"], 9)

    @patch(
        "spark_llm_summarization.experiments.result_backup.shutil.which",
        return_value="/tools/rclone",
    )
    def test_failed_background_upload_recovers_and_resume_does_not_repeat_inference(
        self, _available
    ):
        from spark_llm_summarization.experiments.result_backup import (
            BackupTransferError,
            ResultBackup,
        )
        from spark_llm_summarization.experiments.upload_queue import UploadQueue

        cloud = LocalCloud(self.root / "cloud")
        failed = []

        def transfer(operation, source, destination, *flags):
            if operation == "copy" and "/runs/" in str(destination) and not failed:
                failed.append(str(destination))
                raise BackupTransferError("temporary upload outage")
            return cloud(operation, source, destination, *flags)

        backup = ResultBackup(self.local, "fixture:retry-background")
        queue = UploadQueue(
            backup, reserve_bytes=1, max_pending_bytes=1024**3,
            source_directory=self.remote, retry_seconds=0.01,
        )
        with patch.object(backup, "_rclone", side_effect=transfer):
            self.execute_batch(backup=queue)
        self.assertEqual(len(self.transport.submissions), 9)
        self.assertEqual(len(failed), 1)
        self.assertEqual(queue.status()["pending_runs"], 0)

        resumed_backup = ResultBackup(self.local, "fixture:retry-background")
        resumed = UploadQueue(
            resumed_backup, reserve_bytes=1, max_pending_bytes=1024**3,
            source_directory=self.remote,
        )
        with patch.object(resumed_backup, "_rclone", side_effect=cloud):
            self.execute_batch(backup=resumed)
        self.assertEqual(len(self.transport.submissions), 9)
        self.assertEqual(resumed.status()["pending_runs"], 0)

    def prepare_budget_campaign(self):
        conditions = [
            dict(
                id=policy,
                manifest=str(self.evaluation),
                gpu_workers=1,
                partition_policy=policy,
            )
            for policy in ("equal_count", "token_balanced")
        ]
        self.freeze(purpose="benchmark", name="budget", conditions=conditions)
        for destination in (self.local, self.remote):
            shutil.copytree(self.root / "budget", destination / "budget")

    def test_time_budget_finishes_a_policy_pair_and_resumes_without_duplicates(self):
        self.prepare_budget_campaign()
        clock = [0.0]
        request = self.transport.request

        def advance_after_attempt(operation, campaign, **fields):
            receipt = request(operation, campaign, **fields)
            if operation == "attempt":
                clock[0] = 4000.0
            return receipt

        with patch(
            "spark_llm_summarization.experiments.study.time.monotonic",
            side_effect=lambda: clock[0],
        ), patch.object(
            self.transport, "request", side_effect=advance_after_attempt
        ):
            self.execute_batch(campaigns=["budget"], max_hours=1)

        status = read_json(self.local / "status.json")
        report = summarize_campaign(self.local / "budget")
        self.assertEqual(status["state"], "time_budget_reached")
        self.assertEqual(status["phase"], "between_policy_blocks")
        self.assertTrue(status["stopped_at_block_boundary"])
        self.assertFalse(status["campaign_complete"])
        self.assertIsNone(status["current_run"])
        self.assertEqual(status["time_budget_hours"], 1)
        self.assertEqual(len(self.transport.submissions), 2)
        self.assertFalse(report["complete"])
        succeeded = [run for run in report["runs"] if run["state"] == "success"]
        self.assertEqual(len(succeeded), 2)
        self.assertTrue(all(run["repetition"] == 1 for run in succeeded))

        markers = list((self.local / "control").glob("*-verified.json"))
        saved = {path: path.read_bytes() for path in markers}
        self.execute_batch(campaigns=["budget"], max_hours=1)

        self.assertEqual(len(self.transport.submissions), 6)
        self.assertTrue(summarize_campaign(self.local / "budget")["complete"])
        self.assertEqual(saved, {path: path.read_bytes() for path in saved})
        self.assertEqual(
            read_json(self.local / "status.json")["state"], "study_complete"
        )
        self.assertTrue(
            all(
                len(list(path.glob("attempt-*"))) == 1
                for path in (self.remote / "budget/attempts").iterdir()
            )
        )

    def test_expired_pool_preflight_starts_no_job(self):
        self.prepare_budget_campaign()
        clock = [0.0]
        require_idle = self.transport.require_idle

        def long_preflight(config):
            records = require_idle(config)
            clock[0] = 4000.0
            return records

        with patch(
            "spark_llm_summarization.experiments.study.time.monotonic",
            side_effect=lambda: clock[0],
        ), patch.object(self.transport, "require_idle", side_effect=long_preflight):
            self.execute_batch(campaigns=["budget"], max_hours=1)

        self.assertFalse((self.remote / "budget/attempts").exists())
        self.assertFalse(list((self.local / "control").glob("*-verified.json")))
        self.assertEqual(
            read_json(self.local / "status.json")["state"], "time_budget_reached"
        )

    def test_invalid_time_budget_fails_before_controller_creation(self):
        for value in (False, True, 0, -1, float("inf"), float("nan"), "16"):
            with self.subTest(value=value), self.assertRaisesRegex(
                ValueError, "positive finite"
            ):
                run_study(self.local, self.transport, max_hours=value)

        self.assertFalse((self.local / "control").exists())

    def test_named_supporting_campaign_does_not_require_unrelated_campaigns(self):
        for root in (self.local, self.remote):
            (root / "principal").rename(root / "execution-policy")
            shutil.rmtree(root / "natural")

        self.execute_batch(campaigns=["execution-policy"])

        self.assertTrue(summarize_campaign(self.local / "execution-policy")["complete"])
        self.assertEqual(len(self.transport.submissions), 6)
        self.assertEqual(
            read_json(self.local / "status.json")["state"], "study_complete"
        )

    def test_invalid_or_duplicate_campaign_selection_is_rejected(self):
        for campaigns in (
            [],
            ["principal", "principal"],
            ["../principal"],
            ["/principal"],
        ):
            with self.subTest(campaigns=campaigns), self.assertRaises(ValueError):
                stage_sequence(self.local, campaigns)

    def test_calibration_saves_every_run_and_resumes_without_resubmitting(self):
        validation = self.manifest("held-out", "validation")
        validation_manifest = read_json(validation)
        validation_manifest["profile"] = "calibration"
        validation.write_text(json.dumps(validation_manifest))
        conditions = [
            dict(
                id=role,
                manifest=str(manifest),
                gpu_workers=1,
                partition_policy="equal_count",
            )
            for role, manifest in (("fit", self.calibration), ("validation", validation))
        ]
        campaign, plan = self.freeze(name="cost-calibration", conditions=conditions)
        for root in (self.local, self.remote):
            shutil.copytree(campaign, root / campaign.name)

        self.execute_batch(campaigns=[campaign.name])

        report = summarize_campaign(self.local / campaign.name)
        self.assertTrue(report["complete"])
        self.assertEqual(len(self.transport.submissions), 6)
        for run in plan["order"]:
            prefix = f"{campaign.name}-{run['order_index'] + 1:03d}-{run['run_id']}"
            receipt = read_json(self.local / "control" / (prefix + "-verified.json"))
            self.assertTrue(receipt["success"])
            self.assertTrue(receipt["bundle_verified"])
            self.assertTrue(receipt["summary_byte_identical"])

        self.execute_batch(campaigns=[campaign.name])

        self.assertEqual(len(self.transport.submissions), 6)

    def test_development_campaign_requires_explicit_execution(self):
        campaign, _ = self.freeze(
            name="development-check", purpose="development_correctness"
        )
        shutil.copytree(campaign, self.local / campaign.name)

        with self.assertRaisesRegex(ValueError, "benchmark or calibration"):
            stage_sequence(self.local, [campaign.name])

    def test_stages_follow_frozen_order_save_every_run_and_skip_verified_work(self):
        expected = [
            run["run_id"]
            for selected in stage_sequence(self.local)
            for run in selected["runs"]
        ]

        self.execute_batch()

        requests = []
        for campaign in ("principal", "natural"):
            plan = load_campaign(self.local / campaign)
            for run in plan["order"]:
                attempt = (
                    self.local / campaign / "attempts" / run["run_id"] / "attempt-0001"
                )
                requests.append(read_json(attempt / "request.json")["run"]["run_id"])
                receipt = (
                    self.local
                    / "control"
                    / f"{campaign}-{run['order_index'] + 1:03d}-{run['run_id']}-verified.json"
                )
                self.assertTrue(read_json(receipt)["summary_byte_identical"])
            self.assertTrue(summarize_campaign(self.local / campaign)["complete"])

        self.assertEqual(requests, expected)
        self.assertEqual(
            read_json(self.local / "status.json")["state"], "study_complete"
        )
        submissions = len(self.transport.submissions)
        pool_checks = sorted((self.local / "control").glob("*-pool-check-*.json"))
        self.assertEqual(len(pool_checks), submissions)
        pool_bytes = {path: path.read_bytes() for path in pool_checks}
        for path in pool_checks:
            check = read_json(path)
            self.assertTrue(check["run_id"])
            self.assertTrue(check["campaign_id"])
            self.assertTrue(check["checked_utc"])
            self.assertEqual(
                check["hosts"], [dict(host="test-worker", gpu_applications="")]
            )

        self.execute_batch()
        self.assertEqual(len(self.transport.submissions), submissions)
        self.assertEqual(pool_bytes, {path: path.read_bytes() for path in pool_checks})
        self.assertEqual(
            len(list((self.local / "control").glob("*-pool-check-*.json"))), submissions
        )
        self.assertEqual(
            len(list((self.local / "bundles").glob("*-complete.tar.gz"))), 3
        )

    def test_failed_run_is_collected_before_batch_stops(self):
        self.transport.fail = True

        with self.assertRaisesRegex(RuntimeError, "evidence saved locally"):
            self.execute_batch()

        self.assertEqual(len(self.transport.submissions), 1)
        self.assertEqual(len(list((self.local / "control").glob("*-verified.json"))), 1)
        self.assertFalse((self.remote / "natural/attempts").exists())
        self.assertEqual(
            read_json(self.local / "status.json")["state"], "stopped_error"
        )
        with self.assertRaisesRegex(RuntimeError, "Review retained"):
            self.execute_batch()

        self.assertEqual(len(self.transport.submissions), 1)

    def test_interrupted_copy_resumes_collection_without_repeating_gpu_work(self):
        self.transport.corrupt_copy = True

        with self.assertRaisesRegex(ValueError, "checksum differs"):
            self.execute_batch()

        self.assertEqual(len(self.transport.submissions), 1)
        self.assertFalse(list((self.local / "control").glob("*-verified.json")))
        self.transport.corrupt_copy = False
        self.execute_batch()

        self.assertEqual(len(self.transport.submissions), 9)
        self.assertEqual(
            read_json(self.local / "status.json")["accepted_and_locally_verified"], 3
        )
        self.assertEqual(
            len(list((self.remote / "principal/attempts").glob("*/attempt-*"))), 6
        )

    def test_existing_controller_lock_rejects_a_second_batch(self):
        (self.local / "control").mkdir()
        with (self.local / "control/controller.lock").open("a") as lock:
            import fcntl

            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with self.assertRaisesRegex(RuntimeError, "Another study controller"):
                self.execute_batch()

        self.assertFalse(self.transport.submissions)

    def test_local_report_revalidates_using_the_retained_package(self):
        result = frozen_report(self.local, "principal")

        self.assertEqual(result["plan"], load_campaign(self.local / "principal"))
        self.assertEqual(result["report"]["run_states"], dict(pending=6))

    def test_completion_requires_matching_uncached_local_and_server_audits(self):
        original_request = self.transport.request
        audited_campaigns = []

        def checked_request(operation, campaign, **fields):
            if fields.get("full_audit"):
                self.assertEqual(operation, "report")
                audited_campaigns.append(campaign)

            return original_request(operation, campaign, **fields)

        with patch.object(self.transport, "request", side_effect=checked_request):
            self.execute_batch()

        self.assertEqual(audited_campaigns, ["principal", "principal", "natural"])
        receipts = list((self.local / "control").glob("*-audit-*.json"))
        self.assertEqual(len(receipts), 3)
        for path in receipts:
            receipt = read_json(path)
            self.assertTrue(receipt["full_validation"])
            self.assertTrue(receipt["local_and_server_reports_identical"])

    def test_audit_failure_prevents_completion_and_next_stage(self):
        original_request = self.transport.request

        def mismatched_audit(operation, campaign, **fields):
            result = original_request(operation, campaign, **fields)
            if fields.get("full_audit"):
                result["report"]["interpretation"].append("audit differs")

            return result

        with patch.object(self.transport, "request", side_effect=mismatched_audit):
            with self.assertRaisesRegex(ValueError, "Full campaign audit differs"):
                self.execute_batch()

        self.assertEqual(read_json(self.local / "status.json")["state"], "stopped_error")
        self.assertFalse((self.remote / "natural/attempts").exists())
        self.assertFalse(list((self.local / "control").glob("*-audit-*.json")))
        self.assertFalse(list((self.local / "bundles").glob("*-complete.tar.gz")))

    def test_mismatched_remote_plan_stops_before_submitting_work(self):
        from copy import deepcopy

        original_request = self.transport.request

        def changed_plan(operation, campaign, **fields):
            result = original_request(operation, campaign, **fields)
            if operation == "report":
                result = deepcopy(result)
                result["plan"]["campaign_id"] = "changed"
            return result

        with patch.object(self.transport, "request", side_effect=changed_plan):
            with self.assertRaisesRegex(ValueError, "frozen plans differ"):
                self.execute_batch()

        self.assertFalse(self.transport.submissions)
        self.assertFalse((self.remote / "principal/attempts").exists())

    def test_unfinished_remote_attempt_is_not_restarted(self):
        first = load_campaign(self.remote / "principal")["order"][0]
        attempt = self.remote / "principal/attempts" / first["run_id"] / "attempt-0001"
        attempt.mkdir(parents=True)

        with self.assertRaisesRegex(RuntimeError, "remains unfinished"):
            self.execute_batch()

        self.assertFalse(self.transport.submissions)
        self.assertEqual(list(attempt.parent.iterdir()), [attempt])

    def test_explicit_retry_keeps_uncollected_history_and_is_not_repeated(self):
        first = load_campaign(self.remote / "principal")["order"][0]
        attempt = self.remote / "principal/attempts" / first["run_id"] / "attempt-0001"
        attempt.mkdir(parents=True)
        (attempt / "driver.log").write_text("quota interrupted this attempt\n")

        self.execute_batch(retry_runs=[first["run_id"]])

        local_run = self.local / "principal/attempts" / first["run_id"]
        self.assertEqual(
            (local_run / "attempt-0001/driver.log").read_text(),
            "quota interrupted this attempt\n",
        )
        retry = read_json(local_run / "attempt-0002/request.json")
        self.assertTrue(retry["retried_outside_original_order"])
        self.assertEqual(retry["attempt_number"], 2)
        report = summarize_campaign(self.local / "principal")
        self.assertTrue(report["complete"])
        self.assertEqual(report["attempt_states"], dict(success=6, unfinished=1))
        submissions = len(self.transport.submissions)

        self.execute_batch()

        self.assertEqual(len(self.transport.submissions), submissions)
        self.assertEqual(len(list(local_run.iterdir())), 2)

    def test_explicit_retry_preserves_previously_collected_failure_receipts(self):
        first = load_campaign(self.remote / "principal")["order"][0]
        self.transport.fail = True
        with self.assertRaisesRegex(RuntimeError, "evidence saved locally"):
            self.execute_batch()

        previous = {
            path: path.read_bytes()
            for path in (self.local / "control").glob("*-*.json")
        }
        self.transport.fail = False

        self.execute_batch(retry_runs=[first["run_id"]])

        for path, contents in previous.items():
            self.assertEqual(path.read_bytes(), contents)

        receipt = (
            self.local
            / "control"
            / (f"principal-001-{first['run_id']}-attempt-0002-verified.json")
        )
        self.assertTrue(read_json(receipt)["success"])
        self.assertEqual(read_json(receipt)["attempt_number"], 2)

    def test_unknown_retry_run_is_rejected_before_submission(self):
        with self.assertRaisesRegex(ValueError, "exactly one"):
            self.execute_batch(retry_runs=["r999-unknown"])

        self.assertFalse(self.transport.submissions)

    def test_uncollected_failed_attempt_is_collected_without_an_implicit_retry(self):
        self.transport.fail = True
        self.transport.corrupt_copy = True
        with self.assertRaisesRegex(ValueError, "checksum differs"):
            self.execute_batch()

        self.transport.corrupt_copy = False
        with self.assertRaisesRegex(RuntimeError, "evidence saved locally"):
            self.execute_batch()

        first = load_campaign(self.remote / "principal")["order"][0]
        attempts = self.remote / "principal/attempts" / first["run_id"]
        self.assertEqual([path.name for path in attempts.iterdir()], ["attempt-0001"])
        self.assertEqual(
            summarize_campaign(self.local / "principal")["attempt_states"],
            dict(failed=1),
        )

    def test_ssh_payload_keeps_paths_with_spaces_as_single_arguments(self):
        import json
        import shlex
        import subprocess
        import sys

        connection = StudySSH(
            "user@host", "/remote study's path\nnext line", "/driver python"
        )
        connection.source = (
            "import json, sys\nprint(json.dumps(json.loads(sys.argv[1])))\n"
        )
        with patch(
            "spark_llm_summarization.experiments.study.subprocess.run"
        ) as execute:
            execute.return_value = SimpleNamespace(returncode=0, stdout='{"ok":true}')
            result = connection.request("report", "principal")

        arguments = shlex.split(execute.call_args.args[0][-1])
        self.assertEqual(arguments, ["/driver python", "-"])
        self.assertNotIn("\n", execute.call_args.args[0][-1])
        transported = subprocess.run(
            [sys.executable, "-"],
            input=execute.call_args.kwargs["input"],
            text=True,
            capture_output=True,
            check=True,
        )
        self.assertEqual(json.loads(transported.stdout)["study"], connection.study)
        self.assertTrue(result["ok"])
