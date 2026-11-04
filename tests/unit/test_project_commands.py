"""Check remote command quoting and preservation of collected evidence."""

import fcntl
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import unittest

from spark_llm_summarization.experiments.bundles import (
    create_bundle,
    result_file_signatures,
    verify_bundle,
)
from spark_llm_summarization.experiments.runner import load_campaign
from tests.fixtures.campaigns import CampaignFixture


ROOT = Path(__file__).resolve().parents[2]


class ProjectCommandTests(CampaignFixture, unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.directory = self.root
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
            "source = sys.argv[-2]\n"
            "destination = sys.argv[-1]\n"
            "if source.startswith('test@host:'): source = source.split(':', 1)[1]\n"
            "if destination.startswith('test@host:'): destination = destination.split(':', 1)[1]\n"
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

    def run_command(self, command, *, stage="length-scaling", spec=""):
        return subprocess.run(
            [
                "bash",
                "scripts/project.sh",
                command,
                str(self.settings),
                "principal",
                stage,
                spec,
            ],
            cwd=ROOT,
            env=self.env,
            text=True,
            capture_output=True,
        )

    def run_make(self, command, **variables):
        return subprocess.run(
            [
                "make",
                "--no-print-directory",
                command,
                f"ENV_FILE={self.settings}",
                *(f"{key}={value}" for key, value in variables.items()),
            ],
            cwd=ROOT,
            env=self.env,
            text=True,
            capture_output=True,
        )

    def configure_personal_roots(self):
        self.remote_root = self.directory / "remote studies"
        self.local_root = self.directory / "local studies"
        values = dict(
            SERVER="test@host",
            SSH_KEY="",
            REMOTE_CODE=str(ROOT),
            REMOTE_PYTHON=sys.executable,
            REMOTE_STUDIES_ROOT=str(self.remote_root),
            LOCAL_STUDIES_ROOT=str(self.local_root),
        )
        self.settings.write_text(
            "".join(f"{key}={shlex.quote(value)}\n" for key, value in values.items())
        )

    def prepared_bundle(self):
        campaign, plan = self.freeze(name="prepared-campaign", repetitions=1)
        family = self.directory / "prepared family"
        family.mkdir()
        campaign.rename(family / "principal")
        checks = family / "checks"
        checks.mkdir()
        (checks / "required pairs.json").write_text('{"preserved":true}\n')
        archive = self.directory / "prepared study.tar.gz"
        create_bundle(family, archive)

        return family, plan, archive

    def test_install_preserves_the_prepared_frozen_study_with_spaces(self):
        family, plan, archive = self.prepared_bundle()
        self.remote_study = self.directory / "new remote study"
        self.configure()

        result = self.run_command("install", spec=str(archive))

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(load_campaign(self.remote_study / "principal"), plan)
        self.assertEqual(
            (self.remote_study / "checks/required pairs.json").read_bytes(),
            (family / "checks/required pairs.json").read_bytes(),
        )
        verify_bundle(archive, directory=self.remote_study)

    def test_install_refuses_an_existing_remote_destination_without_replacing_it(self):
        _, _, archive = self.prepared_bundle()
        retained = self.remote_study / "keep.txt"
        retained.write_text("previous study evidence\n")

        result = self.run_command("install", spec=str(archive))

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("already exists", result.stderr)
        self.assertEqual(retained.read_text(), "previous study evidence\n")
        self.assertEqual(list(self.remote_study.iterdir()), [retained])
        commands = [json.loads(line) for line in self.log.read_text().splitlines()]
        self.assertFalse(any(Path(command[0]).name == "scp.py" for command in commands))

    def test_install_rejects_a_corrupt_local_bundle_before_upload(self):
        _, _, archive = self.prepared_bundle()
        with archive.open("ab") as stream:
            stream.write(b"corrupted archive")

        self.remote_study = self.directory / "new remote study"
        self.configure()

        result = self.run_command("install", spec=str(archive))

        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.remote_study.exists())
        remote_archive = self.remote_study.with_name(
            self.remote_study.name + "-install.tar.gz"
        )
        self.assertFalse(remote_archive.exists())
        commands = [json.loads(line) for line in self.log.read_text().splitlines()]
        self.assertFalse(any(Path(command[0]).name == "scp.py" for command in commands))

    def test_postprocessing_workflow_lock_blocks_legacy_mutations_before_ssh(self):
        self.local_study.mkdir()
        (self.local_study / "status.json").write_text('{"state":"study_complete"}')
        control = self.local_study / "control"
        control.mkdir()
        with (control / "workflow.lock").open("a") as stream:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
            for command in ("run", "collect", "run-all"):
                with self.subTest(command=command):
                    result = self.run_command(command)

                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("workflow is running", result.stderr)

        self.assertFalse(self.log.exists())
        self.assertEqual(
            json.loads((self.local_study / "status.json").read_text()),
            {"state": "study_complete"},
        )

    def test_shared_af_profile_previews_selected_campaign_without_ssh(self):
        campaign, _ = self.freeze(name="natural-partition", repetitions=1)
        self.configure_personal_roots()
        study = self.local_root / "af-natural-20261103"
        study.mkdir(parents=True)
        campaign.rename(study / "natural-partition")

        result = self.run_make("preview-all", STUDY="af")

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            [stage["campaign"] for stage in json.loads(result.stdout)],
            ["natural-partition"],
        )
        self.assertFalse(self.log.exists())
        self.assertFalse((study / "status.json").exists())

    def test_shared_profile_preserves_distinct_local_and_remote_directories(self):
        self.configure_personal_roots()
        remote = self.remote_root / "chunk-size-supporting-20261101"
        local = self.local_root / "chunk-size-calibration-20261102"
        remote.mkdir(parents=True)
        local.mkdir(parents=True)
        (remote / "status.json").write_text('{"location":"remote fixture"}')
        (local / "status.json").write_text('{"location":"local fixture"}')

        result = self.run_make("status", STUDY="chunk-size")

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('"location": "remote fixture"', result.stdout)
        self.assertIn('"location": "local fixture"', result.stdout)

    def test_shared_profile_run_defaults_to_its_first_campaign(self):
        self.configure_personal_roots()
        campaign = self.remote_root / "af-natural-20261103/natural-partition"
        script = campaign / "source/scripts/run_experiments.py"
        script.parent.mkdir(parents=True)
        script.write_text("import json, sys\nprint(json.dumps(sys.argv[1:]))\n")

        result = self.run_make("run", STUDY="af")

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), ["run", str(campaign)])

    def test_shared_profile_can_use_roots_from_legacy_personal_settings(self):
        remote = self.remote_study.parent / "af-natural-20261103"
        remote.mkdir()
        (remote / "status.json").write_text('{"selected":"af"}')

        result = self.run_make("status", STUDY="af")

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('"selected": "af"', result.stdout)

    def test_make_without_study_preserves_legacy_selection(self):
        (self.remote_study / "status.json").write_text('{"selected":"legacy"}')

        result = self.run_make("status")

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('"selected": "legacy"', result.stdout)

    def test_personal_roots_default_to_shared_principal_study(self):
        self.configure_personal_roots()
        remote = self.remote_root / "study-fp16-20261031T102217Z"
        remote.mkdir(parents=True)
        (remote / "status.json").write_text('{"selected":"principal"}')

        result = self.run_make("status")

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('"selected": "principal"', result.stdout)

    def test_shared_profile_rejects_unknown_study_before_ssh(self):
        result = self.run_make("status", STUDY="unknown-study")

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Unknown or incomplete study: unknown-study", result.stderr)
        self.assertFalse(self.log.exists())

    def test_shared_profile_forwards_session_limit_before_ssh(self):
        self.configure_personal_roots()

        result = self.run_make("preview-all", STUDY="af", MAX_HOURS="0")

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("--max-hours must be a positive finite number", result.stderr)
        self.assertFalse(self.log.exists())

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

    def test_freeze_uses_deployed_package_with_reused_python_environment(self):
        code = self.directory / "deployed tools"
        script = code / "scripts/run_experiments.py"
        script.parent.mkdir(parents=True)
        output = self.directory / "freeze-invocation.json"
        self.env["INVOCATION_FILE"] = str(output)
        script.write_text(
            "import json, os, sys\n"
            "from pathlib import Path\n"
            "Path(os.environ['INVOCATION_FILE']).write_text(json.dumps(dict("
            "argv=sys.argv, pythonpath=os.environ['PYTHONPATH'])))\n"
        )
        self.configure(remote_code=code)
        specification = str(self.directory / "campaign spec.toml")
        result = self.run_command("freeze", spec=specification)

        self.assertEqual(result.returncode, 0, result.stderr)
        invocation = json.loads(output.read_text())
        self.assertEqual(invocation["pythonpath"], str(code / "src"))
        self.assertEqual(
            invocation["argv"],
            [
                str(script),
                "freeze",
                "--spec",
                specification,
                "--output",
                str(self.remote_study / "principal"),
            ],
        )

    def test_preview_forwards_and_validates_session_hours_without_ssh(self):
        with self.settings.open("a") as stream:
            stream.write('STUDY_MAX_HOURS="0"\n')

        result = self.run_command("preview-all")

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("--max-hours must be a positive finite number", result.stderr)
        self.assertFalse(self.log.exists())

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

    def test_collection_seeds_all_frozen_campaigns_for_local_preview(self):
        plans = {}
        for name in ("principal", "natural", "supporting"):
            campaign, plan = self.freeze(name=name, repetitions=1)
            campaign.rename(self.remote_study / name)
            plans[name] = plan

        collected = self.run_command("collect")

        self.assertEqual(collected.returncode, 0, collected.stderr)
        for name, plan in plans.items():
            self.assertEqual(load_campaign(self.local_study / name), plan)

        preview = self.run_command("preview-all")

        self.assertEqual(preview.returncode, 0, preview.stderr)
        self.assertEqual(
            [stage["campaign"] for stage in json.loads(preview.stdout)],
            ["principal", "natural"],
        )
        self.assertFalse((self.local_study / "status.json").exists())

    def test_collection_preserves_existing_working_campaign(self):
        campaign, _ = self.freeze(name="principal", repetitions=1)
        campaign.rename(self.remote_study / "principal")
        collected = self.run_command("collect")
        self.assertEqual(collected.returncode, 0, collected.stderr)
        local = self.local_study / "principal"
        (local / "local-checkpoint.txt").write_text("retained local progress\n")
        before = result_file_signatures(local)
        (self.remote_study / "principal/later-server-output.txt").write_text("new\n")

        repeated = self.run_command("collect")

        self.assertEqual(repeated.returncode, 0, repeated.stderr)
        self.assertEqual(result_file_signatures(local), before)
        self.assertFalse((local / "later-server-output.txt").exists())
        self.assertTrue(
            (self.local_study / "evidence/principal/later-server-output.txt").exists()
        )

    def test_collection_refuses_symbolic_link_working_campaign(self):
        campaign, _ = self.freeze(name="principal", repetitions=1)
        campaign.rename(self.remote_study / "principal")
        self.local_study.mkdir()
        target = self.directory / "unrelated-data"
        target.mkdir()
        (target / "keep.txt").write_text("preserve\n")
        (self.local_study / "principal").symlink_to(target, target_is_directory=True)

        result = self.run_command("collect")

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("symbolic-link campaign", result.stderr)
        self.assertEqual((target / "keep.txt").read_text(), "preserve\n")
        self.assertFalse((self.local_study / "evidence").exists())
