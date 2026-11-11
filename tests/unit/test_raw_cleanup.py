"""Raw cleanup, frozen validation and offline analysis use recoverable evidence."""

from contextlib import redirect_stdout
import io
from importlib import metadata
import os
from pathlib import Path
import shutil
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from spark_llm_summarization.artifacts import file_sha256, read_json
from spark_llm_summarization.experiments.bundles import extract_bundle
from spark_llm_summarization.experiments.raw_cache import RawResultCache, inventory
from spark_llm_summarization.experiments.result_backup import BackupError, ResultBackup
from spark_llm_summarization.experiments.runner import load_campaign
from spark_llm_summarization.experiments.study import frozen_report, run_study
from spark_llm_summarization.experiments.study_remote import (
    _checkpoint_operation,
    validation_context,
)
from spark_llm_summarization.experiments.workflows import analyze
from spark_llm_summarization.experiments.upload_queue import UploadQueue
from tests.fixtures.campaigns import CampaignFixture, ROOT
from tests.fixtures.cloud_backup import LocalCloud
from tests.unit.test_study_controller import LocalTransport


class RawTransport(LocalTransport):
    def request(self, operation, campaign, **fields):
        with validation_context(
            self.root, self.root / campaign, full_audit=fields.get("full_audit", False)
        ):
            if operation in {"bundle", "checkpoint"}:
                directory = self.root / campaign
                return _checkpoint_operation(
                    self.root, directory, load_campaign(directory),
                    dict(fields, operation=operation, campaign=campaign),
                )

            return super().request(operation, campaign, **fields)


class RawCleanupTests(CampaignFixture, unittest.TestCase):
    def setUp(self):
        super().setUp()
        directory, self.plan = self.freeze(
            name="paired",
            purpose="benchmark",
            conditions=[
                dict(
                    id="equal",
                    manifest=str(self.evaluation),
                    gpu_workers=1,
                    partition_policy="equal_count",
                )
            ],
        )
        self.local, self.driver = self.root / "local", self.root / "driver"
        for root in (self.local, self.driver):
            shutil.copytree(directory, root / "paired")

        self.transport = RawTransport(self.driver, self.successful_executor)
        self.cloud = LocalCloud(self.root / "cloud")
        binary = self.root / "bin"
        binary.mkdir()
        executable = binary / "rclone"
        executable.write_text(
            "#!/usr/bin/env python3\n"
            "import os, shutil, sys\n"
            "from pathlib import Path\n"
            "args = sys.argv[1:]\n"
            "if args[:1] == ['--config']: args = args[2:]\n"
            "assert args[0] == 'copyto', args\n"
            "source = Path(os.environ['FIXTURE_CLOUD_ROOT']) / args[1].split(':', 1)[1]\n"
            "shutil.copyfile(source, args[2])\n"
        )
        executable.chmod(0o700)
        environment = patch.dict(
            os.environ,
            {
                "PATH": str(binary) + os.pathsep + os.environ["PATH"],
                "FIXTURE_CLOUD_ROOT": str(self.cloud.directory),
            },
        )
        environment.start()
        self.addCleanup(environment.stop)

    def backup(self):
        return ResultBackup(
            self.local,
            "fixture:results",
            cleanup_archives=True,
            cleanup_raw=True,
            source_directory=self.driver,
            reserve_bytes=1,
        )

    def execute(self, backup=None):
        backup = backup or self.backup()
        with (
            patch.object(backup, "_rclone", side_effect=self.cloud),
            redirect_stdout(io.StringIO()),
        ):
            run_study(self.local, self.transport, campaigns=("paired",), backup=backup)
        return backup

    def test_cleanup_resume_full_audit_and_analysis_preserve_results(self):
        self.execute()
        self.assertEqual(len(self.transport.submissions), 3)
        saved = read_json(self.local / "paired/reports/summary.json")
        run_id = self.plan["order"][0]["run_id"]
        cache = RawResultCache(self.local, "paired")
        record = cache.record(run_id)
        self.assertTrue(record["evicted"])
        for root in (self.local, self.driver):
            self.assertFalse(list((root / "bundles").glob("*.tar.gz")))
            self.assertFalse(
                (
                    root
                    / "paired/attempts"
                    / run_id
                    / "attempt-0001/result/corpus.json"
                ).exists()
            )
            self.assertTrue(
                (
                    root
                    / "paired/attempts"
                    / run_id
                    / "attempt-0001/result/metrics.json"
                ).exists()
            )
            self.assertTrue(
                (
                    root
                    / "paired/attempts"
                    / run_id
                    / "attempt-0001/result/summaries.json"
                ).exists()
            )

        self.assertEqual(frozen_report(self.local, "paired")["report"], saved)
        self.assertEqual(
            frozen_report(self.local, "paired", full_audit=True)["report"], saved
        )
        with cache.materialize_run(run_id):
            self.assertEqual(
                inventory(cache.campaign / "attempts" / run_id), record["inventory"]
            )
        self.assertFalse(
            (cache.campaign / "attempts" / run_id / record["evicted"][0]).exists()
        )

        with redirect_stdout(io.StringIO()):
            exit_code = analyze(
                ROOT, {"paired": self.local / "paired"}, self.root / "analysis"
            )
        self.assertEqual(exit_code, 0)
        self.assertEqual(
            read_json(self.root / "analysis/paired-export/campaign-summary.json"), saved
        )
        self.execute()
        self.assertEqual(len(self.transport.submissions), 3)

    def test_corrupt_cloud_restoration_retains_compact_evidence_and_does_not_rerun(
        self,
    ):
        self.execute()
        run_id = self.plan["order"][0]["run_id"]
        cache = RawResultCache(self.local, "paired")
        record = cache.record(run_id)
        receipt = read_json(self.local / record["receipt"])
        archive = (
            self.cloud.directory
            / receipt["destination"].split(":", 1)[1]
            / record["archive"]
        )
        archive.write_bytes(b"corrupt")
        with self.assertRaisesRegex(ValueError, "checksum differs"):
            with cache.materialize_run(run_id):
                self.fail("Corrupt evidence reached the validator")
        self.assertEqual(len(self.transport.submissions), 3)
        self.assertEqual(
            frozen_report(self.local, "paired")["report"]["run_states"], {"success": 3}
        )

    def test_changed_retained_file_is_not_accepted_as_compact_evidence(self):
        self.execute()
        run_id = self.plan["order"][0]["run_id"]
        metrics = (
            self.local / "paired/attempts" / run_id / "attempt-0001/result/metrics.json"
        )
        metrics.write_text("changed")
        with self.assertRaisesRegex(ValueError, "Retained raw evidence differs"):
            RawResultCache(self.local, "paired").record(run_id)
        self.assertEqual(metrics.read_text(), "changed")

    def test_disabling_cleanup_produces_a_self_contained_campaign_archive(self):
        self.execute()
        saved = read_json(self.local / "paired/reports/summary.json")
        backup = ResultBackup(self.local, "fixture:results")

        self.execute(backup)

        archive = self.local / "bundles/paired-evaluation-complete.tar.gz"
        destination = self.root / "restored-copy/paired"
        extract_bundle(archive, destination)
        restored = frozen_report(destination.parent, "paired", full_audit=True)
        self.assertEqual(restored["report"], saved)
        self.assertEqual(restored["report"]["run_states"], {"success": 3})
        cached = self.transport.request("bundle", "paired", stage=None)
        self.assertEqual(archive.read_bytes(), Path(cached["path"]).read_bytes())
        self.assertEqual(len(self.transport.submissions), 3)

    def test_cloud_corruption_before_cleanup_keeps_raw_files_and_driver_archives(self):
        backup = self.backup()

        def corrupt_download(operation, source, destination, *flags):
            if operation == "copy" and ":" in str(source):
                directory = self.cloud.directory / str(source).split(":", 1)[1]
                archive = next(directory.rglob("*-attempt.tar.gz"))
                archive.write_bytes(b"corrupt")
            return self.cloud(operation, source, destination, *flags)

        with (
            patch.object(backup, "_rclone", side_effect=corrupt_download),
            redirect_stdout(io.StringIO()),
        ):
            with self.assertRaisesRegex(BackupError, "Restored checkpoint differs"):
                run_study(
                    self.local, self.transport, campaigns=("paired",), backup=backup
                )

        run_id = self.plan["order"][0]["run_id"]
        for root in (self.local, self.driver):
            self.assertTrue(
                (
                    root
                    / "paired/attempts"
                    / run_id
                    / "attempt-0001/result/corpus.json"
                ).exists()
            )
        self.assertTrue(list((self.driver / "bundles").glob("*.tar.gz")))
        self.assertEqual(len(self.transport.submissions), 1)

    def test_original_driver_archive_is_restored_exactly_and_budget_failure_is_safe(
        self,
    ):
        self.execute()
        run_id = self.plan["order"][0]["run_id"]
        cache = RawResultCache(self.driver, "paired")
        record = cache.record(run_id)
        name = next(iter(record["original_archives"]))
        archive = self.driver / name
        self.assertTrue(cache.restore_original_archive(archive))
        self.assertEqual(
            file_sha256(archive), Path(str(archive) + ".sha256").read_text().strip()
        )
        with patch(
            "spark_llm_summarization.experiments.storage.shutil.disk_usage"
        ) as usage:
            usage.return_value.free = 0
            archive.unlink()
            with patch.object(cache, "_download") as download:
                with self.assertRaisesRegex(ValueError, "disk budget"):
                    cache.restore_original_archive(archive)

                download.assert_not_called()
                self.assertFalse(archive.exists())

            with self.assertRaisesRegex(ValueError, "disk budget"):
                with cache.materialize_run(run_id):
                    self.fail("A restoration exceeded its budget")

    def test_interrupted_cleanup_resumes_without_repeating_completed_inference(self):
        unlink = Path.unlink
        interrupted = False

        def interrupt(path, *arguments, **options):
            nonlocal interrupted
            if (
                not interrupted
                and path.name == "corpus.json"
                and "attempts" in path.parts
            ):
                interrupted = True
                raise OSError("Synthetic cleanup interruption")
            return unlink(path, *arguments, **options)

        with patch.object(Path, "unlink", interrupt):
            with self.assertRaisesRegex(BackupError, "Raw cleanup stopped"):
                self.execute()

        self.assertEqual(len(self.transport.submissions), 1)
        self.execute()
        self.assertEqual(len(self.transport.submissions), 3)
        self.assertEqual(
            read_json(self.local / "status.json")["state"], "study_complete"
        )

    def test_cleanup_preserves_separate_driver_and_controller_validation_environments(self):
        original = self.transport.request
        distributions = list(metadata.distributions())
        driver_package = SimpleNamespace(
            metadata={"Name": "driver-environment-fixture"}, version="1"
        )

        def driver_request(*arguments, **options):
            with patch(
                "spark_llm_summarization.experiments.validation_cache.metadata.distributions",
                return_value=[*distributions, driver_package],
            ):
                return original(*arguments, **options)

        with patch.object(self.transport, "request", side_effect=driver_request):
            self.execute()

        run = self.plan["order"][0]["run_id"]
        local = RawResultCache(self.local, "paired").record(run)
        driver = RawResultCache(self.driver, "paired").record(run)
        self.assertNotEqual(local["validators"], driver["validators"])
        for root, record in ((self.local, local), (self.driver, driver)):
            identity = read_json(root / "control/validation-cache/paired/last-operation.json")["validator_identity"]
            self.assertEqual(set(record["validators"].values()), {identity})
            self.assertFalse(any(
                (root / "paired/attempts" / run / name).exists()
                for name in record["evicted"]
            ))

        self.assertEqual(len(self.transport.submissions), 3)

    def test_background_worker_compacts_both_copies_and_finishes_all_backups(self):
        backup = self.backup()
        queue = UploadQueue(
            backup,
            reserve_bytes=1,
            max_pending_bytes=1024**2,
            source_directory=self.driver,
        )
        with (
            patch.object(backup, "_rclone", side_effect=self.cloud),
            redirect_stdout(io.StringIO()),
        ):
            run_study(self.local, self.transport, campaigns=("paired",), backup=queue)

        self.assertEqual(len(self.transport.submissions), 3)
        self.assertEqual(queue.status()["pending_runs"], 0)
        self.assertEqual(queue.status()["completed_runs"], 3)
        self.assertIsNotNone(queue.status()["last_raw_cleanup"])
        self.assertFalse(list((self.driver / "bundles").glob("*.tar.gz")))

    def test_declared_policy_comparisons_survive_compaction_without_duplicate_runs(
        self,
    ):
        directory, plan = self.freeze(
            name="shared",
            purpose="benchmark",
            conditions=[
                dict(
                    id=policy,
                    manifest=str(self.evaluation),
                    gpu_workers=1,
                    partition_policy=policy,
                )
                for policy in ("equal_count", "token_balanced")
            ],
        )
        for root in (self.local, self.driver):
            shutil.copytree(directory, root / "shared")

        backup = self.backup()
        with (
            patch.object(backup, "_rclone", side_effect=self.cloud),
            redirect_stdout(io.StringIO()),
        ):
            run_study(self.local, self.transport, campaigns=("shared",), backup=backup)

        report = read_json(self.local / "shared/reports/summary.json")
        self.assertTrue(report["policy_comparisons"])
        self.assertEqual(len(self.transport.submissions), len(plan["order"]))
        self.assertEqual(frozen_report(self.local, "shared")["report"], report)
        self.assertEqual(
            frozen_report(self.local, "shared", full_audit=True)["report"], report
        )

    def test_failed_attempt_is_retained_when_an_explicit_retry_succeeds(self):
        self.transport.fail = True
        with self.assertRaisesRegex(RuntimeError, "Run failed"):
            self.execute()

        run_id = self.plan["order"][0]["run_id"]
        previous = inventory(self.driver / "paired/attempts" / run_id / "attempt-0001")
        self.transport.fail = False
        backup = self.backup()
        with (
            patch.object(backup, "_rclone", side_effect=self.cloud),
            redirect_stdout(io.StringIO()),
        ):
            run_study(
                self.local,
                self.transport,
                campaigns=("paired",),
                retry_runs=(run_id,),
                backup=backup,
            )

        self.assertEqual(len(self.transport.submissions), 4)
        self.assertEqual(
            inventory(self.driver / "paired/attempts" / run_id / "attempt-0001"),
            previous,
        )
        record = RawResultCache(self.local, "paired").record(run_id)
        self.assertEqual(
            [row["state"] for row in record["attempt_records"]], ["failed", "success"]
        )
        self.assertTrue(
            all(name.startswith("attempt-0002/") for name in record["evicted"])
        )


if __name__ == "__main__":
    unittest.main()
