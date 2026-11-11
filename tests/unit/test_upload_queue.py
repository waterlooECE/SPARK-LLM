"""Background transfers preserve durable requests, disk budgets and honest status."""

from pathlib import Path
import errno
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from spark_llm_summarization.artifacts import json_bytes
from spark_llm_summarization.experiments.result_backup import (
    BackupError,
    BackupTransferError,
)
from spark_llm_summarization.experiments.upload_queue import UploadQueue


class FixtureBackup:
    def __init__(self, study):
        self.study = study.resolve()
        self.remote = "fixture:results"
        self.calls = []
        self.failures = 0
        self.started = threading.Event()
        self.release = threading.Event()
        self.release.set()

    def checkpoint(self, campaign, run, proof):
        self.calls.append(run["run_id"])
        self.started.set()
        if not self.release.wait(5):
            raise AssertionError("Fixture transfer was not released")
        if self.failures:
            self.failures -= 1
            raise BackupTransferError("temporary cloud outage")
        return dict(
            destination="fixture:results/run",
            verification="rclone_check_download",
            verified_utc="2026-11-06T00:00:00+00:00",
            run_id=run["run_id"],
            campaign=campaign,
            attempt_number=1,
        )


class UploadQueueTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.study = self.root / "checkpoints"
        (self.study / "control").mkdir(parents=True)
        (self.study / "bundles").mkdir()
        self.source = self.root / "driver-results"
        self.source.mkdir()
        self.backup = FixtureBackup(self.study)
        self.addCleanup(self.backup.release.set)

    def queue(self, **options):
        queue = UploadQueue(
            self.backup,
            reserve_bytes=100,
            max_pending_bytes=1000,
            source_directory=self.source,
            **options,
        )
        self.addCleanup(queue.close)
        return queue

    def checkpoint(self, queue, name="r001"):
        for kind in ("attempt", "reports"):
            (self.study / f"bundles/{name}-{kind}.tar.gz").write_bytes(b"x" * 10)
        proof = self.study / "control" / (name + ".json")
        proof.write_bytes(
            json_bytes(
                dict(
                    run_id=name,
                    attempt_number=1,
                    bundle_verified=True,
                    summary_byte_identical=True,
                    attempt_archive=f"bundles/{name}-attempt.tar.gz",
                    report_archive=f"bundles/{name}-reports.tar.gz",
                )
            )
        )
        return queue.checkpoint("campaign", dict(run_id=name), proof)

    def wait_for(self, predicate):
        deadline = time.monotonic() + 4
        while not predicate():
            if time.monotonic() > deadline:
                self.fail("Timed out waiting for fixture upload")
            time.sleep(0.01)

    def test_enqueued_is_not_verified_and_does_not_block_next_admission(self):
        queue = self.queue()
        self.backup.release.clear()
        queue.start()
        queued = self.checkpoint(queue)
        self.assertTrue(queued["queued"])
        self.assertNotIn("verified_utc", queued)
        self.assertTrue(self.backup.started.wait(3))
        with patch(
            "spark_llm_summarization.experiments.upload_queue.shutil.disk_usage",
            return_value=SimpleNamespace(free=10000),
        ):
            queue.before_run()
        self.assertEqual(queue.status()["pending_runs"], 1)
        self.backup.release.set()
        queue.drain()
        self.assertEqual(queue.status()["pending_runs"], 0)

    def test_deferred_outage_retains_work_and_recovers_after_restart(self):
        queue = self.queue(background=False, retry_seconds=100)
        queue.start()
        self.backup.failures = 1

        self.assertTrue(self.checkpoint(queue)["queued"])
        self.assertTrue(self.checkpoint(queue, "r002")["queued"])
        queue.max_pending_bytes = 1
        with patch(
            "spark_llm_summarization.experiments.upload_queue.shutil.disk_usage",
            return_value=SimpleNamespace(free=10000),
        ):
            queue.before_run()

        self.assertIsNone(queue.worker)
        self.assertEqual(self.backup.calls, ["r001"])
        self.assertEqual(queue.status()["pending_runs"], 2)
        self.assertIsNone(queue.status()["max_pending_archive_bytes"])
        queue.close()

        resumed = self.queue(background=False)
        resumed.start()
        resumed.drain()
        self.assertEqual(self.backup.calls, ["r001", "r001", "r002"])
        self.assertEqual(resumed.status()["pending_runs"], 0)
        self.checkpoint(resumed)
        self.assertEqual(self.backup.calls, ["r001", "r001", "r002"])

    def test_deferred_storage_guard_waits_for_free_space(self):
        queue = self.queue(background=False)
        queue.start()
        free = [50]
        errors = []

        def wait_for_storage():
            try:
                queue.before_run()
            except BaseException as error:
                errors.append(error)

        with patch(
            "spark_llm_summarization.experiments.upload_queue.shutil.disk_usage",
            side_effect=lambda path: SimpleNamespace(free=free[0]),
        ):
            admission = threading.Thread(target=wait_for_storage)
            admission.start()
            try:
                self.wait_for(lambda: queue.status()["waiting_for_storage"])
                self.assertTrue(admission.is_alive())
                free[0] = 10000
                with queue.condition:
                    queue.condition.notify_all()
                admission.join(timeout=3)

                self.assertFalse(admission.is_alive())
                self.assertEqual(errors, [])
                self.assertFalse(queue.status()["waiting_for_storage"])
            finally:
                free[0] = 10000
                with queue.condition:
                    queue.condition.notify_all()
                admission.join(timeout=3)

    def test_deferred_corrupt_proof_blocks_admission_and_keeps_the_archive(self):
        queue = self.queue(background=False, retry_seconds=0.01)
        queue.start()
        self.backup.failures = 1
        self.checkpoint(queue)
        (self.study / "control/r001.json").write_text("corrupt proof")
        time.sleep(0.02)

        with self.assertRaisesRegex(BackupError, "integrity failure"):
            queue.before_run()

        self.assertEqual(self.backup.calls, ["r001"])
        self.assertTrue((self.study / "bundles/r001-attempt.tar.gz").is_file())

    def test_pending_request_survives_restart_and_completed_request_is_not_repeated(
        self,
    ):
        queued = self.queue()
        self.checkpoint(queued)
        queued.close()
        resumed = self.queue()
        resumed.start()
        resumed.drain()
        self.assertEqual(self.backup.calls, ["r001"])
        saved = self.checkpoint(resumed)
        self.assertNotIn("queued", saved)
        self.assertEqual(self.backup.calls, ["r001"])

    def test_transfer_failure_retries_and_keeps_attempt_history(self):
        queue = self.queue(retry_seconds=0.01)
        self.backup.failures = 1
        queue.start()
        self.checkpoint(queue)
        self.wait_for(lambda: queue.status()["pending_runs"] == 0)
        self.assertEqual(self.backup.calls, ["r001", "r001"])
        queue.close()
        self.assertEqual(len(list((queue.directory / "attempts").glob("*.json"))), 2)

    def test_failed_upload_allows_work_until_disk_or_backlog_budget_is_reached(self):
        queue = self.queue(retry_seconds=100)
        self.backup.failures = 1
        queue.start()
        self.checkpoint(queue)
        self.wait_for(lambda: bool(queue.status()["failed_requests"]))
        with patch(
            "spark_llm_summarization.experiments.upload_queue.shutil.disk_usage",
            return_value=SimpleNamespace(free=10000),
        ):
            queue.before_run()
            queue.max_pending_bytes = 1
            finished = threading.Event()
            admission = threading.Thread(target=lambda: (queue.before_run(), finished.set()))
            admission.start()
            try:
                self.wait_for(lambda: queue.status()["waiting_for_storage"])
                self.assertFalse(finished.is_set())
                self.assertEqual(queue.status()["pending_runs"], 1)
                queue.retry_after = 0
                queue.failures.clear()
                with queue.condition:
                    queue.condition.notify_all()
                admission.join(timeout=3)
                self.assertTrue(finished.is_set())
                queue.drain()
            finally:
                queue.max_pending_bytes = 1000
                with queue.condition:
                    queue.condition.notify_all()
                admission.join(timeout=3)

    def test_both_controller_and_driver_filesystems_are_checked(self):
        queue = self.queue()

        def disk_usage(path):
            return SimpleNamespace(free=50 if path == self.source else 10000)

        with patch(
            "spark_llm_summarization.experiments.upload_queue.shutil.disk_usage",
            side_effect=disk_usage,
        ) as usage:
            with patch.object(queue.condition, "wait", side_effect=RuntimeError("observed pause")):
                with self.assertRaisesRegex(RuntimeError, "observed pause"):
                    queue.before_run()
            self.assertTrue(queue.status()["waiting_for_storage"])
        self.assertEqual(
            {call.args[0] for call in usage.call_args_list}, {self.study, self.source}
        )

    def test_quota_probe_failure_waits_without_admitting_new_work(self):
        queue = self.queue()
        with (
            patch("spark_llm_summarization.experiments.upload_queue.available_bytes",
                  return_value=10000),
            patch("spark_llm_summarization.experiments.upload_queue.require_writable",
                  side_effect=OSError(errno.EDQUOT, "Disk quota exceeded")),
            patch.object(queue.condition, "wait", side_effect=RuntimeError("observed pause")),
        ):
            with self.assertRaisesRegex(RuntimeError, "observed pause"):
                queue.before_run()

        self.assertTrue(queue.status()["waiting_for_storage"])
        self.assertIn("quota", queue.status()["storage_error"])
        self.assertEqual(self.backup.calls, [])

    def test_changed_proof_blocks_new_work_without_uploading_or_deleting_it(self):
        queue = self.queue()
        self.checkpoint(queue)
        proof = self.study / "control/r001.json"
        proof.write_text("changed proof")
        queue.start()
        self.wait_for(lambda: bool(queue.status()["integrity_error"]))
        with self.assertRaisesRegex(BackupError, "integrity failure"):
            queue.before_run()
        self.assertEqual(self.backup.calls, [])
        self.assertTrue(proof.exists())

    def test_destination_changes_and_concurrent_workers_are_rejected(self):
        queue = self.queue()
        queue.start()
        other = self.queue()
        with self.assertRaisesRegex(BackupError, "Another upload worker"):
            other.start()
        self.backup.remote = "other:results"
        with self.assertRaisesRegex(BackupError, "another destination"):
            self.queue()


if __name__ == "__main__":
    unittest.main()
