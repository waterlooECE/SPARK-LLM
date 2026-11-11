"""Storage failures must block admission without destroying prior evidence."""

import errno
from pathlib import Path
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from spark_llm_summarization.experiments.storage import (
    available_bytes,
    configure_account_storage,
    copy_file_atomic,
    require_writable,
    StorageUnavailable,
)


class StorageTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.study = self.root / "results"
        self.study.mkdir()

    def test_account_budget_limits_large_filesystem_free_space(self):
        configure_account_storage((self.study,), self.root, 1)
        with (
            patch(
                "spark_llm_summarization.experiments.storage.shutil.disk_usage",
                return_value=SimpleNamespace(free=100 * 2**30),
            ),
            patch(
                "spark_llm_summarization.experiments.storage.subprocess.run",
                return_value=SimpleNamespace(stdout="1048575\taccount\n"),
            ),
        ):
            self.assertEqual(available_bytes(self.study), 1024)

    def test_failed_account_measurement_never_falls_back_to_filesystem_space(self):
        configure_account_storage((self.study,), self.root, 1)
        with patch(
            "spark_llm_summarization.experiments.storage.subprocess.run",
            side_effect=subprocess.CalledProcessError(1, ["du"]),
        ):
            with self.assertRaises(StorageUnavailable):
                available_bytes(self.study)

    def test_policy_cannot_silently_change_or_cover_another_account(self):
        configure_account_storage((self.study,), self.root, 1)
        with self.assertRaisesRegex(ValueError, "policy differs"):
            configure_account_storage((self.study,), self.root, 2)

        with self.assertRaisesRegex(ValueError, "inside the account"):
            configure_account_storage((self.root,), self.study, 1)

    def test_write_probe_detects_quota_failure_and_releases_its_temporary_file(self):
        with patch(
            "spark_llm_summarization.experiments.storage.os.fsync",
            side_effect=OSError(errno.EDQUOT, "Disk quota exceeded"),
        ):
            with self.assertRaises(OSError):
                require_writable(self.study)

        self.assertEqual(list(self.study.iterdir()), [])

    def test_failed_copy_preserves_the_previous_summary(self):
        source, target = self.root / "new.json", self.study / "summary.json"
        source.write_bytes(b"new report")
        target.write_bytes(b"previous verified report")

        def quota_failure(incoming, outgoing):
            outgoing.write(b"partial")
            raise OSError(errno.EDQUOT, "Disk quota exceeded")

        with patch(
            "spark_llm_summarization.experiments.storage.shutil.copyfileobj",
            side_effect=quota_failure,
        ):
            with self.assertRaises(OSError):
                copy_file_atomic(source, target)

        self.assertEqual(target.read_bytes(), b"previous verified report")
        self.assertEqual(list(self.study.iterdir()), [target])
        copy_file_atomic(source, target)
        self.assertEqual(target.read_bytes(), source.read_bytes())


if __name__ == "__main__":
    unittest.main()
