"""Check remote command quoting and preservation of collected evidence."""

import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]


class ProjectCommandTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="spark-llm-commands-")
        self.addCleanup(self.temporary.cleanup)
        self.directory = Path(self.temporary.name)
        self.remote_study = self.directory / "remote study"
        self.local_study = self.directory / "local study"
        self.remote_study.mkdir()
        self.bin = self.directory / "bin"
        self.bin.mkdir()
        self.log = self.directory / "commands.jsonl"
        self.write_executable(
            "ssh",
            "import subprocess, sys\n"
            "result = subprocess.run(['/bin/bash', '-c', sys.argv[-1]])\n"
            "raise SystemExit(result.returncode)\n",
        )
        self.write_executable(
            "scp",
            "import os, shutil, sys\n"
            "source = sys.argv[-2].split(':', 1)[1]\n"
            "destination = sys.argv[-1]\n"
            "shutil.copyfile(source, destination)\n"
            "if os.environ.get('CORRUPT_COPY') and source.endswith('.tar.gz'):\n"
            "    with open(destination, 'ab') as stream: stream.write(b'changed')\n",
        )
        self.env = dict(
            os.environ,
            PATH=str(self.bin) + os.pathsep + os.environ["PATH"],
            COMMAND_LOG=str(self.log),
        )
        self.settings = self.directory / "settings.env"
        self.configure()

    def write_executable(self, name, body):
        script = self.bin / name
        implementation = script.with_suffix(".py")
        implementation.write_text(
            "import json, os, sys\n"
            "with open(os.environ['COMMAND_LOG'], 'a') as stream:\n"
            "    stream.write(json.dumps(sys.argv) + '\\n')\n" + body
        )
        script.write_text(
            "#!/bin/bash\nexec "
            + shlex.quote(sys.executable)
            + " "
            + shlex.quote(str(implementation))
            + ' "$@"\n'
        )
        script.chmod(0o755)

    def configure(self, *, remote_code=ROOT):
        values = dict(
            SERVER="test@host",
            SSH_KEY="",
            REMOTE_CODE=str(remote_code),
            REMOTE_STUDY=str(self.remote_study),
            REMOTE_PYTHON=sys.executable,
            LOCAL_STUDY=str(self.local_study),
        )
        self.settings.write_text(
            "".join(f"{key}={shlex.quote(value)}\n" for key, value in values.items())
        )

    def run_command(self, command, *, stage="length-scaling"):
        return subprocess.run(
            [
                "bash",
                "scripts/project.sh",
                command,
                str(self.settings),
                "principal",
                stage,
            ],
            cwd=ROOT,
            env=self.env,
            text=True,
            capture_output=True,
        )

    def test_local_controller_blocks_run_and_collection_before_ssh(self):
        self.local_study.mkdir()
        (self.local_study / "status.json").write_text('{"state":"running"}')
        for command in ("run", "collect", "run-all"):
            with self.subTest(command=command):
                result = self.run_command(command)

                self.assertNotEqual(result.returncode, 0)
                self.assertIn("controller is running", result.stderr)

        self.assertFalse(self.log.exists())

    def test_run_uses_frozen_source_and_preserves_paths_with_spaces(self):
        script = self.remote_study / "principal/source/scripts/run_experiments.py"
        script.parent.mkdir(parents=True)
        output = self.directory / "invocation.json"
        self.env["INVOCATION_FILE"] = str(output)
        script.write_text(
            "import json, os, sys\n"
            "from pathlib import Path\n"
            "Path(os.environ['INVOCATION_FILE']).write_text(json.dumps(dict("
            "argv=sys.argv, pythonpath=os.environ['PYTHONPATH'])))\n"
        )
        result = self.run_command("run", stage="batching")

        self.assertEqual(result.returncode, 0, result.stderr)
        invocation = json.loads(output.read_text())

        self.assertEqual(
            invocation["argv"],
            [
                str(script),
                "run",
                str(self.remote_study / "principal"),
                "--through-stage",
                "batching",
            ],
        )
        self.assertEqual(
            invocation["pythonpath"], str(self.remote_study / "principal/source/src")
        )

    def test_deploy_rejects_frozen_source_before_copying(self):
        campaign = self.directory / "frozen campaign"
        campaign.mkdir()
        (campaign / "plan.json").write_text("{}")
        self.configure(remote_code=campaign / "source")
        result = self.run_command("deploy")

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("frozen campaign", result.stderr)

    def test_collection_retains_snapshots_and_publishes_only_verified_copies(self):
        source = self.remote_study / "evidence.txt"
        source.write_text("first observation\n")
        first = self.run_command("collect")

        self.assertEqual(first.returncode, 0, first.stderr)
        first_copy = (self.local_study / "evidence").resolve()
        source.write_text("second observation\n")
        second = self.run_command("collect")

        self.assertEqual(second.returncode, 0, second.stderr)
        second_copy = (self.local_study / "evidence").resolve()

        self.assertNotEqual(first_copy, second_copy)
        self.assertEqual((first_copy / source.name).read_text(), "first observation\n")
        self.assertEqual(
            (second_copy / source.name).read_text(), "second observation\n"
        )
        source.write_text("third observation\n")
        self.env["CORRUPT_COPY"] = "1"
        corrupt = self.run_command("collect")

        self.assertNotEqual(corrupt.returncode, 0)
        self.assertEqual((self.local_study / "evidence").resolve(), second_copy)
        verified = self.run_command("verify")

        self.assertEqual(verified.returncode, 0, verified.stderr)
