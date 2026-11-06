"""Exercise cloud checkpoint integrity and interrupted uploads without credentials."""

import csv
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from spark_llm_summarization.artifacts import file_sha256, read_json
from spark_llm_summarization.experiments.archive_cache import archived_file
from spark_llm_summarization.experiments.bundles import create_bundle
from spark_llm_summarization.experiments.result_backup import BackupError, ResultBackup
from spark_llm_summarization.experiments.study import (
    StudySSH,
    _mirror_server_status,
    publish_status,
    seed_local_campaigns,
)
from tests.fixtures.campaigns import CampaignFixture


class ResultBackupTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="result backup ")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.study = self.root / "study"
        self.study.mkdir()
        self.archive = self.study / "attempt.tar.gz"
        self.archive.write_bytes(b"retained compressed bytes")
        self.cloud = self.root / "cloud"
        self.calls = []
        self.fail_marker_check = False
        self.corrupt_upload = False
        self.size_only_copy = False
        available = patch(
            "spark_llm_summarization.experiments.result_backup.shutil.which",
            return_value="/tools/rclone",
        )
        available.start()
        self.addCleanup(available.stop)
        self.backup = ResultBackup(self.study, "uwaterloo:research/results")

    def rclone(self, operation, source, destination, *flags):
        self.calls.append((operation, flags))
        if ":" in str(source):
            source = self.cloud / str(source).split(":", 1)[1]
            shutil.copytree(source, destination, dirs_exist_ok=True)
            return

        source = Path(source)
        target = self.cloud / destination.split(":", 1)[1]
        for path in source.rglob("*"):
            if not path.is_file():
                continue

            copied = target / path.relative_to(source)
            if operation == "copy":
                self.assertIn("--immutable", flags)
                copied.parent.mkdir(parents=True, exist_ok=True)
                if copied.exists() and copied.read_bytes() != path.read_bytes():
                    if (
                        self.size_only_copy
                        and copied.stat().st_size == path.stat().st_size
                    ):
                        continue

                    raise BackupError("Immutable upload differs")

                if copied.exists():
                    if (
                        "--checksum" not in flags
                        and copied.stat().st_mtime_ns != path.stat().st_mtime_ns
                    ):
                        raise BackupError("Immutable upload timestamp differs")

                    continue

                shutil.copy2(path, copied)
                if self.corrupt_upload:
                    copied.write_bytes(b"corrupt")
            else:
                self.assertIn("--download", flags)
                if not copied.exists() or copied.read_bytes() != path.read_bytes():
                    raise BackupError("Downloaded content differs")

        if source.name == "marker" and operation == "check" and self.fail_marker_check:
            self.fail_marker_check = False
            raise BackupError("Connection lost after marker upload")

    def publish(self):
        with patch.object(self.backup, "_rclone", side_effect=self.rclone):
            return self.backup._publish("campaign/run", [self.archive], kind="fixture")

    def test_upload_is_verified_before_marker_and_unchanged_receipt_is_reused(self):
        saved = self.publish()
        calls = list(self.calls)
        self.assertEqual(
            [operation for operation, flags in calls],
            ["copy", "check", "copy", "check"],
        )
        self.assertEqual(
            saved["files"]["attempt.tar.gz"]["sha256"], file_sha256(self.archive)
        )
        self.assertEqual(self.publish(), saved)
        self.assertEqual(self.calls, calls)
        marker = next(self.cloud.rglob("upload-complete.json"))
        self.assertEqual(read_json(marker)["verification"], "rclone_check_download")

    def test_connection_loss_after_marker_upload_can_resume_without_overwriting(self):
        self.fail_marker_check = True
        with self.assertRaisesRegex(BackupError, "Connection lost"):
            self.publish()

        self.assertFalse(list(self.backup.control.glob("*.json")))
        marker = next(self.cloud.rglob("upload-complete.json"))
        original = marker.read_bytes()

        self.publish()

        self.assertEqual(marker.read_bytes(), original)
        self.assertEqual(len(list(self.backup.control.glob("*.json"))), 1)
        self.assertTrue(self.archive.is_file())

    def test_corrupt_upload_has_no_completion_marker_or_success_receipt(self):
        self.corrupt_upload = True
        with self.assertRaisesRegex(BackupError, "Downloaded content differs"):
            self.publish()

        self.assertFalse(list(self.cloud.rglob("upload-complete.json")))
        self.assertFalse(list(self.backup.control.glob("*.json")))
        self.assertEqual(self.archive.read_bytes(), b"retained compressed bytes")

    def test_changed_source_cannot_reuse_an_old_receipt_or_replace_remote_bytes(self):
        self.publish()
        self.archive.write_bytes(b"changed")

        with self.assertRaisesRegex(BackupError, "Immutable upload differs"):
            self.publish()

        copied = next(self.cloud.rglob("attempt.tar.gz"))
        self.assertEqual(copied.read_bytes(), b"retained compressed bytes")

    def test_same_size_cloud_conflict_is_rejected_by_download_verification(self):
        self.size_only_copy = True
        target = self.cloud / "research/results/study/campaign/run/attempt.tar.gz"
        target.parent.mkdir(parents=True)
        conflicting = b"x" * self.archive.stat().st_size
        target.write_bytes(conflicting)

        with self.assertRaisesRegex(BackupError, "Downloaded content differs"):
            self.publish()

        self.assertEqual([operation for operation, _ in self.calls], ["copy", "check"])
        self.assertEqual(target.read_bytes(), conflicting)
        self.assertFalse(list(self.cloud.rglob("upload-complete.json")))
        self.assertFalse(list(self.backup.control.glob("*.json")))

    def test_backup_rejects_links_and_paths_outside_the_study(self):
        outside = self.root / "secret"
        outside.write_text("not evidence")
        link = self.study / "link"
        link.symlink_to(outside)
        for path in [outside, link]:
            with self.subTest(path=path), self.assertRaises(BackupError):
                self.backup._publish("campaign/run", [path])

    def test_rclone_errors_are_actionable_and_uploads_have_a_timeout(self):
        with patch(
            "spark_llm_summarization.experiments.result_backup.subprocess.run",
            side_effect=subprocess.CalledProcessError(1, ["rclone"]),
        ) as execute:
            with self.assertRaisesRegex(BackupError, "resume the same study"):
                self.backup._rclone("check", "source", "remote:", "--download")

        self.assertEqual(execute.call_args.kwargs["timeout"], 3600)
        self.assertEqual(execute.call_args.kwargs["stdin"], subprocess.DEVNULL)

    def test_private_configuration_path_is_passed_without_reading_its_contents(self):
        config = self.root / "private-rclone.conf"
        config.write_text("private-credential-do-not-capture")
        with patch(
            "spark_llm_summarization.experiments.result_backup.subprocess.run"
        ) as execute:
            backup = ResultBackup(self.study, "mega:SPARK-LLM", rclone_config=config)
            backup._rclone("copy", "source", "mega:SPARK-LLM/test")

        command = execute.call_args.args[0]
        self.assertEqual(command[:3], ["rclone", "--config", str(config.resolve())])
        self.assertNotIn("private-credential-do-not-capture", str(execute.call_args))
        self.assertEqual(list(self.study.rglob("*.conf")), [])

    def test_missing_configuration_fails_before_an_upload(self):
        with self.assertRaisesRegex(BackupError, "configuration file does not exist"):
            ResultBackup(
                self.study, "mega:SPARK-LLM", rclone_config=self.root / "missing"
            )

    def test_missing_rclone_fails_before_creating_checkpoint_directories(self):
        study = self.root / "missing-uploader"
        with patch(
            "spark_llm_summarization.experiments.result_backup.shutil.which",
            return_value=None,
        ):
            with self.assertRaisesRegex(BackupError, "Install rclone"):
                ResultBackup(study, "fixture:results")

        self.assertFalse(study.exists())

    def checkpoint(self, *, state="success"):
        raw = self.study / "raw-results"
        raw.mkdir()
        (raw / "output.txt").write_text("retained summaries and traces")
        self.archive = self.study / "bundles/attempt.tar.gz"
        create_bundle(raw, self.archive)
        paths = [self.archive, Path(str(self.archive) + ".sha256")]
        with patch.object(self.backup, "_rclone", side_effect=self.rclone):
            return self.backup._publish(
                "fixture/runs/r001/attempt-0001",
                paths,
                kind="run_checkpoint",
                campaign_id="fixture",
                run_id="r001",
                attempt_number=1,
                state=state,
            )

    def test_cleanup_requires_restoration_and_keeps_raw_results_and_checksums(self):
        receipt = self.checkpoint()
        original = self.archive.read_bytes()
        checksum = file_sha256(self.archive)
        with patch.object(self.backup, "_rclone", side_effect=self.rclone):
            result = self.backup.cleanup_checkpoint_archives(receipt)

        self.assertEqual(result["bytes_reclaimed"], len(original))
        self.assertFalse(self.archive.exists())
        self.assertTrue(Path(str(self.archive) + ".sha256").is_file())
        self.assertEqual(
            (self.study / "raw-results/output.txt").read_text(),
            "retained summaries and traces",
        )
        self.assertEqual(
            archived_file(
                self.study,
                self.archive,
                sha256=checksum,
                campaign_id="fixture",
                run_id="r001",
                attempt_number=1,
            ),
            receipt,
        )
        with patch.object(self.backup, "_rclone", side_effect=self.rclone):
            self.backup.restore_archive(self.archive)
        self.assertEqual(self.archive.read_bytes(), original)

    def test_corrupt_cloud_copy_cannot_trigger_local_cleanup(self):
        receipt = self.checkpoint()
        original = self.archive.read_bytes()
        target = (
            self.cloud
            / receipt["destination"].split(":", 1)[1]
            / "bundles/attempt.tar.gz"
        )
        target.write_bytes(b"x" * len(original))

        with patch.object(self.backup, "_rclone", side_effect=self.rclone):
            with self.assertRaisesRegex(BackupError, "Restored checkpoint differs"):
                self.backup.cleanup_checkpoint_archives(receipt)

        self.assertEqual(self.archive.read_bytes(), original)
        self.assertFalse((self.study / "control/archive-cache").exists())

    def test_upload_failure_and_failed_attempt_never_allow_cleanup(self):
        receipt = self.checkpoint(state="failed")
        with self.assertRaisesRegex(BackupError, "successful run"):
            self.backup.cleanup_checkpoint_archives(receipt)
        self.assertTrue(self.archive.exists())

        receipt = dict(receipt, state="success")
        with self.assertRaisesRegex(BackupError, "unchanged saved upload receipt"):
            self.backup.cleanup_checkpoint_archives(receipt)
        self.assertTrue(self.archive.exists())

    def test_restore_budgets_stop_before_download_or_deletion(self):
        receipt = self.checkpoint()
        original = self.archive.read_bytes()
        for maximum, free in ((1, 10 * 1024**3), (4 * 1024**3, 0)):
            with (
                self.subTest(maximum=maximum, free=free),
                patch.object(self.backup, "_rclone") as transfer,
                patch("spark_llm_summarization.experiments.result_backup.shutil.disk_usage") as usage,
            ):
                self.backup.raw_restore_max_bytes = maximum
                usage.return_value.free = free
                with self.assertRaisesRegex(BackupError, "disk budget"):
                    self.backup.cleanup_checkpoint_archives(receipt)

                transfer.assert_not_called()
                self.assertEqual(self.archive.read_bytes(), original)

    def test_interruption_before_delete_resumes_using_durable_references(self):
        receipt = self.checkpoint()
        with (
            patch.object(self.backup, "_rclone", side_effect=self.rclone),
            patch.object(Path, "unlink", side_effect=OSError("simulated interruption")),
        ):
            with self.assertRaisesRegex(OSError, "simulated interruption"):
                self.backup.cleanup_checkpoint_archives(receipt)

        self.assertTrue(self.archive.exists())
        self.assertTrue(list((self.study / "control/archive-cache").glob("*.json")))
        with patch.object(self.backup, "_rclone", side_effect=self.rclone):
            self.backup.cleanup_checkpoint_archives(receipt)
        self.assertFalse(self.archive.exists())

    def test_unknown_missing_archive_or_changed_receipt_cannot_be_treated_as_evicted(
        self,
    ):
        receipt = self.checkpoint()
        self.archive.unlink()
        with self.assertRaisesRegex(BackupError, "missing without a cleanup record"):
            self.backup._verify_retained_files(receipt)


    def test_changed_upload_receipt_invalidates_an_evicted_archive_reference(self):
        receipt = self.checkpoint()
        with patch.object(self.backup, "_rclone", side_effect=self.rclone):
            self.backup.cleanup_checkpoint_archives(receipt)

        receipt_path = self.backup._receipt_path(receipt)
        receipt_path.write_text("changed receipt")
        with self.assertRaisesRegex(BackupError, "reference is invalid"):
            self.backup.restore_archive(self.archive)
        self.assertFalse(self.archive.exists())


class ServerControllerTransportTests(unittest.TestCase):
    def test_server_progress_is_visible_to_remote_status_and_stops_mirroring_after_exit(
        self,
    ):
        with tempfile.TemporaryDirectory() as temporary:
            study, driver = Path(temporary) / "checkpoints", Path(temporary) / "driver"
            study.mkdir()
            driver.mkdir()
            connection = StudySSH("account@driver", driver, "/python", on_server=True)

            with _mirror_server_status(connection):
                publish_status(study, state="running", phase="uploading_backup")
                self.assertEqual(
                    read_json(study / "status.json"), read_json(driver / "status.json")
                )
                publish_status(study, state="study_complete")

            publish_status(study, state="local_processing")

            self.assertEqual(
                read_json(driver / "status.json")["state"], "study_complete"
            )

    def test_driver_requests_use_local_python_but_workers_still_use_ssh(self):
        connection = StudySSH("account@driver", "/study", "/python", on_server=True)
        with patch(
            "spark_llm_summarization.experiments.study.subprocess.run"
        ) as execute:
            execute.return_value.returncode = 0
            execute.return_value.stdout = '{"ok":true}'
            connection.request("report", "principal")
            self.assertEqual(execute.call_args.args[0], ["/python", "-"])

            connection.request("probe", "principal", server="account@worker")
            self.assertEqual(execute.call_args.args[0][0], "ssh")
            self.assertIn("account@worker", execute.call_args.args[0])

    def test_server_collection_needs_no_scp(self):
        with tempfile.TemporaryDirectory() as temporary:
            source, target = Path(temporary) / "source", Path(temporary) / "target"
            source.write_bytes(b"original archive")
            connection = StudySSH("account@driver", "/study", "/python", on_server=True)
            with patch(
                "spark_llm_summarization.experiments.study.subprocess.run"
            ) as execute:
                connection.copy(source, target)

            self.assertEqual(target.read_bytes(), source.read_bytes())
            execute.assert_not_called()


class ServerStudySeedingTests(CampaignFixture, unittest.TestCase):
    @patch(
        "spark_llm_summarization.experiments.result_backup.shutil.which",
        return_value="/tools/rclone",
    )
    def test_mapping_upload_is_flat_verified_and_does_not_replace_frozen_archives(
        self, _available
    ):
        from spark_llm_summarization.artifacts import file_sha256

        directory, plan = self.freeze(name="paired", purpose="benchmark")
        before = (directory / "plan.json").read_bytes()
        backup = ResultBackup(self.root, "mega:SPARK-LLM", experiment_number=4)
        with patch.object(backup, "_rclone") as transfer:
            frozen = backup.frozen_inputs("paired")

        mapping = backup.mappings["paired"]
        self.assertEqual(
            set(mapping["files"]), {"experiment-runs.csv", "experiment-runs.csv.sha256"}
        )
        self.assertIn(f"/{plan['campaign_id']}/index/", mapping["destination"])
        self.assertEqual(
            [call.args[0] for call in transfer.call_args_list[:4]],
            ["copy", "check", "copy", "check"],
        )
        archive = self.root / next(
            name for name in frozen["files"] if name.endswith(".tar.gz")
        )
        archive_hash = file_sha256(archive)
        mapping_path = next(
            (backup.control / plan["campaign_id"]).rglob("experiment-runs.csv")
        )
        with mapping_path.open() as stream:
            rows = list(csv.DictReader(stream))
        self.assertEqual({row["experiment_number"] for row in rows}, {"4"})
        self.assertEqual(
            {row["run_id"] for row in rows}, {run["run_id"] for run in plan["order"]}
        )

        resumed = ResultBackup(self.root, "mega:SPARK-LLM", experiment_number=4)
        with patch.object(resumed, "_rclone") as transfer:
            resumed.frozen_inputs("paired")

        transfer.assert_not_called()
        self.assertEqual((directory / "plan.json").read_bytes(), before)
        self.assertEqual(file_sha256(archive), archive_hash)

    def test_seed_copies_declarations_and_rejects_conflicts_without_replacing_them(
        self,
    ):
        self.freeze(name="paired", purpose="benchmark")
        declarations = self.root / "checks/required-pairs.json"
        declarations.parent.mkdir()
        declarations.write_text('{"campaign_id":"fixture"}\n')
        local = self.root / "server checkpoints"
        local.mkdir()

        seeded = seed_local_campaigns(
            local, self.root, inputs=["checks/required-pairs.json"]
        )

        self.assertEqual(seeded, ["paired"])
        target = local / "checks/required-pairs.json"
        self.assertEqual(target.read_bytes(), declarations.read_bytes())
        declarations.write_text("changed")
        with self.assertRaisesRegex(ValueError, "declaration differs"):
            seed_local_campaigns(
                local, self.root, inputs=["checks/required-pairs.json"]
            )

        self.assertEqual(target.read_text(), '{"campaign_id":"fixture"}\n')

    def test_seed_rejects_absolute_and_parent_paths(self):
        local = self.root / "server checkpoints"
        local.mkdir()
        for name in ["../outside", str(self.root / "outside")]:
            with (
                self.subTest(name=name),
                self.assertRaisesRegex(ValueError, "relative paths"),
            ):
                seed_local_campaigns(local, self.root, inputs=[name])
