"""Check controller capture and lifecycle using tiny local subprocesses only."""

from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from spark_llm_summarization.artifacts import file_sha256, read_json
from spark_llm_summarization.experiments.controller_launch import launch_controller


class ControllerLaunchTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="controller launch ")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.source = self.root / "repository"
        self.script = self.source / "scripts/run_study.py"
        self.script.parent.mkdir(parents=True)
        (self.source / "scripts/run_experiments.py").write_text("# fixture runner\n")
        for name in ("pyproject.toml", "uv.lock", ".python-version"):
            (self.source / name).write_text(f"fixture {name}\n")

        self.study = self.root / "study"
        self.sleep_patch = patch(
            "spark_llm_summarization.experiments.controller_launch.CAFFEINATE",
            self.root / "no-caffeinate",
        )
        self.sleep_patch.start()
        self.addCleanup(self.sleep_patch.stop)

    def batch(self):
        batches = list((self.study / "control").glob("batch-*"))
        self.assertEqual(len(batches), 1)
        return batches[0]

    def test_foreground_runs_captured_source_and_propagates_exit_status(self):
        self.script.write_text(
            "import json, os, sys\n"
            "from pathlib import Path\n"
            "from spark_llm_summarization.experiments import controller_launch\n"
            "print(json.dumps(dict(arguments=sys.argv[1:], "
            "source=controller_launch.__file__, "
            "pythonpath=os.environ['PYTHONPATH'], pgid=os.getpgrp(), "
            "session=os.getsid(0))))\n"
            "raise SystemExit(7)\n"
        )
        output = io.StringIO()

        with redirect_stdout(output):
            exit_code = launch_controller(
                self.study,
                self.script,
                ["--foreground", "--local-study", "study with spaces"],
                background=False,
            )

        self.assertEqual(exit_code, 7)
        batch = self.batch()
        child = json.loads((batch / "batch.log").read_text())
        self.assertEqual(child["arguments"], ["--local-study", "study with spaces"])
        self.assertEqual(child["pythonpath"], str(batch / "source/src"))
        self.assertTrue(Path(child["source"]).is_relative_to(batch / "source/src"))
        self.assertEqual(child["pgid"], os.getpgrp())
        self.assertEqual(child["session"], os.getsid(0))
        self.assertIn('"arguments"', output.getvalue())

        hashes = read_json(batch / "source-hashes.json")
        for name in (
            "scripts/run_study.py",
            "scripts/run_experiments.py",
            "pyproject.toml",
            "uv.lock",
            ".python-version",
        ):
            self.assertEqual(hashes[name], file_sha256(batch / "source" / name))
            self.assertEqual(
                (batch / "source" / name).read_bytes(),
                (self.source / name).read_bytes(),
            )

    def test_background_retains_log_pid_and_detached_process_session(self):
        completed = self.root / "completed.json"
        self.script.write_text(
            "import json, os, sys\n"
            "from pathlib import Path\n"
            f"path = Path({str(completed)!r})\n"
            "print('fixture background output')\n"
            "path.write_text(json.dumps(dict(arguments=sys.argv[1:], "
            "pid=os.getpid(), session=os.getsid(0))))\n"
        )

        launched = []
        popen = subprocess.Popen

        def start(*arguments, **options):
            process = popen(*arguments, **options)
            launched.append(process)
            return process

        with (
            patch(
                "spark_llm_summarization.experiments.controller_launch.subprocess.Popen",
                side_effect=start,
            ),
            redirect_stdout(io.StringIO()),
        ):
            exit_code = launch_controller(
                self.study, self.script, ["--background", "fixture"], background=True
            )

        self.assertEqual(exit_code, 0)
        self.assertEqual(launched[0].wait(timeout=5), 0)

        self.assertTrue(completed.is_file(), "Fixture controller did not complete")
        child = read_json(completed)
        self.assertEqual(child["arguments"], ["fixture"])
        self.assertEqual(child["session"], child["pid"])
        self.assertEqual(
            (self.study / "control/launcher.pid").read_text().strip(),
            str(child["pid"]),
        )
        self.assertEqual(
            (self.batch() / "batch.log").read_text(), "fixture background output\n"
        )

    def test_foreground_uses_available_sleep_prevention_wrapper(self):
        wrapper = self.root / "caffeinate"
        wrapper.write_text('#!/bin/sh\nshift\nexec "$@"\n')
        wrapper.chmod(0o755)
        self.script.write_text("print('wrapped controller')\n")

        with (
            patch(
                "spark_llm_summarization.experiments.controller_launch.CAFFEINATE",
                wrapper,
            ),
            redirect_stdout(io.StringIO()),
        ):
            result = launch_controller(
                self.study, self.script, ["--foreground"], background=False
            )

        self.assertEqual(result, 0)
        self.assertEqual(
            (self.batch() / "batch.log").read_text(), "wrapped controller\n"
        )

    def test_foreground_interrupt_reaps_child_and_retains_shutdown_output(self):
        child_pid = self.root / "child.pid"
        self.script.write_text(
            "import os, signal, sys, time\n"
            "from pathlib import Path\n"
            "def stop(signum, frame):\n"
            "    print('fixture stopped', flush=True)\n"
            "    raise SystemExit(130)\n"
            "signal.signal(signal.SIGINT, stop)\n"
            f"Path({str(child_pid)!r}).write_text(str(os.getpid()))\n"
            "print('fixture ready', flush=True)\n"
            "time.sleep(30)\n"
        )
        launcher = self.root / "launcher.py"
        launcher.write_text(
            "from pathlib import Path\n"
            "from spark_llm_summarization.experiments import controller_launch\n"
            f"controller_launch.CAFFEINATE = Path({str(self.root / 'absent')!r})\n"
            "raise SystemExit(controller_launch.launch_controller(\n"
            f"    Path({str(self.study)!r}), Path({str(self.script)!r}),\n"
            "    ['--foreground'], background=False))\n"
        )
        environment = dict(os.environ)
        environment["PYTHONPATH"] = str(Path(__file__).resolve().parents[2] / "src")
        process = subprocess.Popen(
            [sys.executable, str(launcher)],
            env=environment,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        try:
            deadline = time.monotonic() + 5
            while not child_pid.exists() and time.monotonic() < deadline:
                time.sleep(0.01)

            self.assertTrue(child_pid.is_file(), "Fixture child did not start")
            pid = int(child_pid.read_text())
            os.killpg(process.pid, signal.SIGINT)
            output, _ = process.communicate(timeout=10)

            self.assertEqual(process.returncode, 130, output.decode())
            with self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)

            self.assertIn(b"fixture stopped", (self.batch() / "batch.log").read_bytes())
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)
                process.communicate()


if __name__ == "__main__":
    unittest.main()
