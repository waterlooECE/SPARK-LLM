"""Capture terminal child failures even when the result filesystem cannot write."""

import errno
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from spark_llm_summarization.experiments.session_supervisor import (
    diagnostic_directory,
    supervise,
)


class SessionSupervisorTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.batch = Path(temporary.name).resolve() / "study/control/workflow"
        scripts = self.batch / "source/scripts"
        scripts.mkdir(parents=True)
        self.script = scripts / "run_study_session.py"
        self.request = self.batch / "request.json"
        self.request.write_text("{}")
        self.diagnostics = diagnostic_directory(self.batch)
        self.log = self.diagnostics / "workflow.log"
        self.log.write_text("retained diagnostic\n")

    def test_killed_child_has_a_terminal_signal_record(self):
        self.script.write_text(
            "import os,signal\nos.kill(os.getpid(),signal.SIGKILL)\n"
        )
        with (self.batch / "lock").open("a+") as lock:
            code = supervise(self.request, lock.fileno())

        self.assertEqual(code, 137)
        outcome = json.loads((self.diagnostics / "supervisor.json").read_text())
        self.assertEqual(outcome["child_returncode"], -signal.SIGKILL)
        self.assertEqual(outcome["state"], "failed")

    def test_quota_failure_preserves_external_outcome_and_log(self):
        self.script.write_text("raise SystemExit(7)\n")
        with (
            (self.batch / "lock").open("a+") as lock,
            patch(
                "spark_llm_summarization.experiments.storage.copy_file_atomic",
                side_effect=OSError(errno.EDQUOT, "Disk quota exceeded"),
            ),
        ):
            self.assertEqual(supervise(self.request, lock.fileno()), 7)

        outcome = json.loads((self.diagnostics / "supervisor.json").read_text())
        self.assertEqual(outcome["child_returncode"], 7)
        self.assertIn("quota", outcome["results_write_error"])
        self.assertIn("retained diagnostic", self.log.read_text())

    def test_unexpected_exit_updates_normal_progress_when_results_are_writable(self):
        study = self.batch.parent.parent
        self.request.write_text(json.dumps(dict(local_study=str(study))))
        (self.batch / "status.json").write_text('{"state":"running"}')
        (study / "status.json").write_text('{"state":"running"}')
        self.script.write_text("raise SystemExit(7)\n")

        with (self.batch / "lock").open("a+") as lock:
            self.assertEqual(supervise(self.request, lock.fileno()), 7)

        status = json.loads((study / "status.json").read_text())
        self.assertEqual(status["state"], "failed")
        self.assertIn("code 7", status["error"])

    def test_supervisor_stop_reaches_the_workflow_and_preserves_its_last_log(self):
        ready = self.batch / "ready"
        self.script.write_text(
            "import time\nfrom pathlib import Path\n"
            "try:\n"
            f"    Path({str(ready)!r}).touch()\n"
            "    time.sleep(30)\n"
            "except KeyboardInterrupt:\n"
            "    print('workflow stopped',flush=True)\n"
            "    raise SystemExit(130)\n"
        )
        root = Path(__file__).resolve().parents[2]
        with (self.batch / "lock").open("a+") as lock, self.log.open("wb") as log:
            process = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "spark_llm_summarization.experiments.session_supervisor",
                    str(self.request),
                    "--lock-fd",
                    str(lock.fileno()),
                ],
                pass_fds=(lock.fileno(),),
                stdout=log,
                stderr=subprocess.STDOUT,
                env=dict(os.environ, PYTHONPATH=str(root / "src")),
            )
            try:
                import time

                deadline = time.monotonic() + 5
                while not ready.exists() and time.monotonic() < deadline:
                    time.sleep(0.02)
                self.assertTrue(ready.exists())
                process.send_signal(signal.SIGTERM)
                self.assertEqual(process.wait(timeout=10), 130)
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait()

        self.assertIn("workflow stopped", self.log.read_text())


if __name__ == "__main__":
    unittest.main()
