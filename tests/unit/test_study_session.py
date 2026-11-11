"""Check detached execution and final processing with local fixture programs."""

from contextlib import redirect_stdout
from dataclasses import replace
import fcntl
import io
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from spark_llm_summarization.artifacts import file_sha256, read_json
from spark_llm_summarization.experiments.catalog import ResolvedStudy, StudyProfile
from spark_llm_summarization.experiments import study_session
from spark_llm_summarization.experiments.study_remote import read_deferrals


ROOT = Path(__file__).resolve().parents[2]


class StudySessionTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="study session ")
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name).resolve()
        self.root = self.directory / "project"
        (self.root / "scripts").mkdir(parents=True)
        (self.root / "configs").mkdir()
        (self.root / "configs/studies.toml").write_text("format_version = 1\n")
        for name in ("pyproject.toml", "uv.lock", ".python-version"):
            shutil.copyfile(ROOT / name, self.root / name)

        for name in study_session.SESSION_SCRIPTS:
            shutil.copyfile(ROOT / "scripts" / name, self.root / "scripts" / name)

        self.study = self.directory / "local study"
        self.events = self.directory / "events.jsonl"
        self.gate = self.directory / "continue-controller"
        self.gate.touch()
        self.requirement = self.directory / "required pairs.json"
        self.requirement.write_text('{"campaign_id":"fixture"}\n')
        profile = StudyProfile(
            id="fixture",
            description="Fixture study",
            directory="fixture",
            local_directory="fixture",
            campaigns=("paired",),
        )
        self.resolved = ResolvedStudy(
            profile, self.study, "/shared/studies/fixture", None
        )
        self.settings = dict(
            SERVER="fixture@host",
            SSH_KEY="keys/identity with spaces",
            REMOTE_CODE="/shared/tools",
            REMOTE_PYTHON="/shared/python",
            UNRELATED_SECRET="private-value-not-to-copy",
        )
        self.sleep_prevention = patch.object(
            study_session, "CAFFEINATE", self.directory / "no-caffeinate"
        )
        self.sleep_prevention.start()
        self.addCleanup(self.sleep_prevention.stop)
        self.write_fixture_programs()

    def record_code(self, stage, *, source="__file__"):
        return (
            "import json, os, sys\n"
            "from pathlib import Path\n"
            "from spark_llm_summarization.experiments.study_session import session_active\n"
            f"with Path({str(self.events)!r}).open('a') as stream:\n"
            f"    stream.write(json.dumps(dict(stage={stage!r}, source={source}, "
            f"session_active=session_active({str(self.study)!r}), "
            "arguments=sys.argv[1:], pid=os.getpid(), process_session=os.getsid(0)))+'\\n')\n"
        )

    def write_fixture_programs(self, *, controller_exit=0):
        controller = self.record_code("controller")
        controller += (
            "import sys,time\n"
            f"gate=Path({str(self.gate)!r})\n"
            "while not gate.exists(): time.sleep(0.01)\n"
        )
        if controller_exit:
            controller += f"raise SystemExit({controller_exit})\n"
        else:
            controller += (
                f"study=Path({str(self.study)!r})\n"
                "import hashlib\n"
                "campaign=study/'paired';(campaign/'reports').mkdir(parents=True)\n"
                "run=dict(run_id='r001-fixture',order_index=0,attempt_count=1,state='success')\n"
                "plan=dict(campaign_id='fixture',order=[run])\n"
                "(campaign/'plan.json').write_text(json.dumps(plan))\n"
                "(campaign/'reports/summary.json').write_text(json.dumps(dict(campaign_id='fixture',runs=[run])))\n"
                "bundles=study/'bundles';bundles.mkdir()\n"
                "remote=dict(campaign_id='fixture',run_id='r001-fixture',state='success',bundles={},summary_sha256='fixture-summary')\n"
                "proof=dict(campaign='paired',run_id='r001-fixture',attempt_number=1,order_index=0,state='success',success=True,bundle_verified=True,summary_byte_identical=True,summary_sha256='fixture-summary')\n"
                "for kind in ['attempt','reports']:\n"
                "    path=bundles/(kind+'.tar.gz');path.write_text('fixture '+kind)\n"
                "    remote['bundles'][kind]=dict(sha256=hashlib.sha256(path.read_bytes()).hexdigest())\n"
                "    proof['attempt_archive' if kind=='attempt' else 'report_archive']=str(path.relative_to(study))\n"
                "prefix=study/'control/paired-001-r001-fixture'\n"
                "Path(str(prefix)+'-remote.json').write_text(json.dumps(remote))\n"
                "Path(str(prefix)+'-verified.json').write_text(json.dumps(proof))\n"
                "(study/'status.json').write_text(json.dumps(dict(state='study_complete')))\n"
            )

        (self.root / "scripts/run_study.py").write_text(controller)

        exporter = self.record_code("export") + (
            "import argparse\n"
            "p=argparse.ArgumentParser();p.add_argument('--campaign');p.add_argument('--output')\n"
            "args=p.parse_args();Path(args.output).mkdir()\n"
        )
        (self.root / "scripts/export_results.py").write_text(exporter)
        quality = self.record_code("quality") + (
            "import argparse\n"
            "p=argparse.ArgumentParser();p.add_argument('--campaign');p.add_argument('--output');"
            "p.add_argument('--requirements')\n"
            "args=p.parse_args();output=Path(args.output);output.mkdir()\n"
            "(output/'quality-report.json').write_text(json.dumps(dict(acceptance=dict(status='inconclusive'))))\n"
            "raise SystemExit(3)\n"
        )
        (self.root / "scripts/validate_summaries.py").write_text(quality)

    def capture_only(self, *, analyze=False, on_server=False):
        with (
            patch.object(
                study_session.subprocess,
                "Popen",
                return_value=SimpleNamespace(pid=12345),
            ),
            redirect_stdout(io.StringIO()),
        ):
            result = study_session.launch_session(
                self.root,
                self.resolved,
                self.settings,
                requirements={"paired": self.requirement},
                max_hours=16,
                retry_runs=["reviewed-run"],
                analyze=analyze,
                on_server=on_server,
            )

        self.assertEqual(result, 0)
        pointer = read_json(self.study / "control/workflow-current.json")
        return Path(pointer["session"])

    def test_server_mode_and_cloud_destination_survive_detached_capture(self):
        self.settings["RESULTS_REMOTE"] = "uwaterloo:research/results"
        self.settings["RESULTS_CLEANUP"] = "archives"
        config = self.directory / "private rclone.conf"
        config.write_text("private-cloud-password")
        self.settings["RCLONE_CONFIG"] = str(config)
        self.resolved = replace(
            self.resolved, profile=replace(self.resolved.profile, experiment_number=4)
        )
        batch = self.capture_only(on_server=True)
        request = read_json(batch / "request.json")

        command = study_session._controller_command(batch / "source", request)

        self.assertIn("--on-server", command)
        self.assertIn("--cleanup-archives", command)
        self.assertEqual(
            command[command.index("--backup-remote") + 1], "uwaterloo:research/results"
        )
        self.assertNotIn("private-value-not-to-copy", str(request))
        self.assertEqual(command[command.index("--rclone-config") + 1], str(config))
        self.assertEqual(command[command.index("--experiment-number") + 1], "4")
        self.assertNotIn("private-cloud-password", str(request))
        self.assertFalse(list((batch / "source").rglob("*.conf")))

    def test_cleanup_rejects_unknown_modes_and_requires_cloud_uploads(self):
        for value in ("raw", "archives"):
            self.settings["RESULTS_CLEANUP"] = value
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "RESULTS_CLEANUP"):
                self.capture_only(on_server=True)

        self.assertFalse((self.study / "control/workflow-current.json").exists())

    def test_background_upload_mode_and_disk_budgets_survive_capture(self):
        self.settings.update(
            RESULTS_REMOTE="mega:SPARK-LLM", RESULTS_UPLOAD_MODE="background",
            RESULTS_UPLOAD_RESERVE_GIB="3", RESULTS_UPLOAD_MAX_PENDING_GIB="0.5",
        )
        batch = self.capture_only(on_server=True)
        request = read_json(batch / "request.json")
        command = study_session._controller_command(batch / "source", request)
        self.assertEqual(command[command.index("--upload-mode") + 1], "background")
        self.assertEqual(command[command.index("--upload-reserve-gib") + 1], "3.0")
        self.assertEqual(command[command.index("--upload-max-pending-gib") + 1], "0.5")

    def test_deferred_mode_survives_capture_and_requires_local_raw_results(self):
        self.settings.update(
            RESULTS_REMOTE="fixture:results",
            RESULTS_UPLOAD_MODE="deferred",
            RESULTS_UPLOAD_RESERVE_GIB="10",
        )
        batch = self.capture_only(on_server=True)
        request = read_json(batch / "request.json")
        command = study_session._controller_command(batch / "source", request)
        self.assertEqual(command[command.index("--upload-mode") + 1], "deferred")
        self.assertEqual(command[command.index("--upload-reserve-gib") + 1], "10.0")
        self.assertNotIn("--upload-max-pending-gib", command)
        self.settings["RESULTS_CLEANUP"] = "raw"
        with self.assertRaisesRegex(ValueError, "retaining local raw"):
            self.capture_only(on_server=True)

    def test_cleanup_restoration_budget_and_sync_reserve_survive_capture(self):
        for mode in ("raw", "archives"):
            with self.subTest(mode=mode):
                self.settings.update(
                    RESULTS_REMOTE="mega:SPARK-LLM", RESULTS_CLEANUP=mode,
                    RESULTS_RAW_RESTORE_MAX_GIB="8", RESULTS_UPLOAD_RESERVE_GIB="3",
                )
                batch = self.capture_only(on_server=True)
                request = read_json(batch / "request.json")
                command = study_session._controller_command(batch / "source", request)

                self.assertEqual(request["cleanup_raw"], mode == "raw")
                option = "--cleanup-raw" if mode == "raw" else "--cleanup-archives"
                self.assertIn(option, command)
                self.assertEqual(command[command.index("--raw-restore-max-gib") + 1], "8.0")
                self.assertEqual(command[command.index("--upload-reserve-gib") + 1], "3.0")

    def test_raw_cleanup_requires_server_hosted_control(self):
        self.settings.update(RESULTS_REMOTE="mega:SPARK-LLM", RESULTS_CLEANUP="raw")
        with self.assertRaisesRegex(ValueError, "server-hosted"):
            self.capture_only()

        self.assertFalse((self.study / "control/workflow-current.json").exists())

    def test_background_upload_requires_server_mode_and_positive_budgets(self):
        self.settings.update(RESULTS_REMOTE="mega:SPARK-LLM", RESULTS_UPLOAD_MODE="background")
        with self.assertRaisesRegex(ValueError, "server-hosted"):
            self.capture_only()
        self.settings["RESULTS_UPLOAD_RESERVE_GIB"] = "nan"
        with self.assertRaisesRegex(ValueError, "disk budgets"):
            self.capture_only(on_server=True)

    def test_account_storage_budget_survives_capture_and_requires_both_fields(self):
        self.settings.update(RESULTS_ACCOUNT_ROOT=str(self.directory))
        with self.assertRaisesRegex(ValueError, "both a root"):
            self.capture_only(on_server=True)

        self.settings["RESULTS_ACCOUNT_BUDGET_GIB"] = "18"
        batch = self.capture_only(on_server=True)
        request = read_json(batch / "request.json")
        command = study_session._controller_command(batch / "source", request)
        self.assertEqual(request["account_storage_budget_gib"], 18.0)
        self.assertEqual(command[command.index("--account-storage-root") + 1], str(self.directory))

    def test_inactive_workflow_without_terminal_status_is_reported_as_failed(self):
        batch = self.capture_only()
        (batch / "status.json").write_text('{"state":"running"}')
        status = study_session.session_status(self.study)
        self.assertFalse(status["active"])
        self.assertEqual(status["state"], "failed")
        self.assertIn("inactive", status["error"])

    def test_capture_retains_known_paths_and_declarations_without_secret_contents(self):
        batch = self.capture_only(analyze=True)
        request = read_json(batch / "request.json")
        self.assertFalse((batch / "runtime.env").exists())
        self.assertNotIn(
            "private-value-not-to-copy", (batch / "request.json").read_text()
        )
        self.assertNotIn("UNRELATED_SECRET", (batch / "request.json").read_text())
        self.assertEqual(
            request["connection"]["identity_file"],
            str(self.root / self.settings["SSH_KEY"]),
        )
        self.assertEqual(request["max_hours"], 16)
        self.assertEqual(request["retry_runs"], ["reviewed-run"])
        copied = batch / "source" / request["requirements"]["paired"]
        self.assertEqual(copied.read_bytes(), self.requirement.read_bytes())

        for name, checksum in read_json(batch / "source-hashes.json").items():
            self.assertEqual(file_sha256(batch / "source" / name), checksum)

    def test_worker_verifies_checkpoints_and_runs_captured_analysis_without_copying(
        self,
    ):
        batch = self.capture_only(analyze=True)
        (self.root / "scripts/run_study.py").write_text(
            "raise RuntimeError('changed source')\n"
        )
        self.requirement.write_text("changed declaration\n")

        result = study_session.run_session(batch / "request.json")

        self.assertEqual(result, 3)
        events = [json.loads(line) for line in self.events.read_text().splitlines()]
        self.assertEqual(
            [item["stage"] for item in events], ["controller", "export", "quality"]
        )
        for item in events:
            self.assertTrue(Path(item["source"]).is_relative_to(batch / "source"))

        status = read_json(batch / "status.json")
        self.assertEqual(status["state"], "complete")
        self.assertEqual(status["analysis_exit_code"], 3)
        self.assertEqual(status["checkpoints"]["paired"]["checkpoint_receipts"], 1)
        self.assertFalse((self.study / "evidence").exists())
        workflow = read_json(Path(status["analysis_output"]) / "workflow.json")
        self.assertEqual(workflow["execution"], "complete")
        self.assertEqual(workflow["quality"], "inconclusive")

    def test_controller_failure_does_not_start_postprocessing(self):
        self.write_fixture_programs(controller_exit=7)
        batch = self.capture_only(analyze=True)

        result = study_session.run_session(batch / "request.json")

        self.assertEqual(result, 7)
        self.assertEqual(read_json(batch / "status.json")["state"], "failed")
        events = [
            json.loads(line)["stage"] for line in self.events.read_text().splitlines()
        ]
        self.assertEqual(events, ["controller"])

    def test_changed_capture_is_rejected_before_any_controller_work(self):
        batch = self.capture_only()
        (batch / "source/scripts/run_study.py").write_text("changed source\n")

        with patch.object(study_session.subprocess, "run") as run:
            result = study_session.run_session(batch / "request.json")

        self.assertEqual(result, 1)
        self.assertEqual(read_json(batch / "status.json")["state"], "failed")
        run.assert_not_called()

    def test_changed_checkpoint_bundle_stops_processing_before_analysis(self):
        batch = self.capture_only()
        self.assertEqual(study_session.run_session(batch / "request.json"), 0)
        (self.study / "bundles/attempt.tar.gz").write_text("changed archive bytes\n")

        with patch.object(
            study_session.subprocess,
            "run",
            return_value=subprocess.CompletedProcess([], 0),
        ):
            result = study_session.run_session(batch / "request.json")

        self.assertEqual(result, 1)
        status = read_json(batch / "status.json")
        self.assertEqual(status["state"], "failed")
        self.assertEqual(status["collection"], "failed")

    def test_existing_controller_lock_blocks_detached_launch(self):
        control = self.study / "control"
        control.mkdir(parents=True)
        with (control / "controller.lock").open("a+") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with patch.object(study_session.subprocess, "Popen") as start:
                with self.assertRaisesRegex(
                    RuntimeError, "controller is already active"
                ):
                    study_session.launch_session(
                        self.root, self.resolved, self.settings
                    )

        start.assert_not_called()
        self.assertEqual(list(control.glob("workflow-*")), [])

    def test_deferral_review_and_evidence_survive_changes_to_original_paths(self):
        original = self.directory / "review/evidence/proof.json"
        original.parent.mkdir(parents=True)
        original.write_text('{"failure":"retained capacity result"}\n')
        review = original.parent.parent / "review.json"
        document = dict(
            format_version=1,
            campaign_id="fixture",
            conditions=[dict(condition_id="unavailable", reason="capacity failure")],
            evidence=[dict(path="evidence/proof.json", sha256=file_sha256(original))],
        )
        review.write_text(json.dumps(document))
        self.resolved = ResolvedStudy(
            self.resolved.profile, self.study, self.resolved.remote_study, review
        )
        batch = self.capture_only()
        original.write_text("changed original evidence\n")

        self.assertEqual(study_session.run_session(batch / "request.json"), 0)

        event = json.loads(self.events.read_text().splitlines()[0])
        arguments = event["arguments"]
        copied_review = Path(arguments[arguments.index("--deferrals") + 1])
        self.assertTrue(copied_review.is_relative_to(batch / "source"))
        self.assertEqual(read_deferrals(copied_review), document)

    def test_detached_child_holds_ownership_through_final_analysis(self):
        self.gate.unlink()
        wrapper = self.directory / "sleep prevention"
        wrapper.write_text('#!/bin/sh\nshift\nexec "$@"\n')
        wrapper.chmod(0o755)
        processes = []
        popen = subprocess.Popen

        def start(*arguments, **options):
            process = popen(*arguments, **options)
            processes.append(process)
            return process

        try:
            with (
                patch.object(study_session.subprocess, "Popen", side_effect=start),
                patch.object(study_session, "CAFFEINATE", wrapper),
                redirect_stdout(io.StringIO()),
            ):
                result = study_session.launch_session(
                    self.root,
                    self.resolved,
                    self.settings,
                    requirements={"paired": self.requirement},
                    analyze=True,
                )

            self.assertEqual(result, 0)
            self.assertTrue(study_session.session_active(self.study))
            with self.assertRaisesRegex(RuntimeError, "already active"):
                study_session.launch_session(self.root, self.resolved, self.settings)

            self.gate.touch()
            self.assertEqual(processes[0].wait(timeout=10), 3)
            self.assertFalse(study_session.session_active(self.study))
            status = study_session.session_status(self.study)
            self.assertEqual(status["state"], "complete")
            self.assertEqual(status["exit_code"], 3)
            self.assertFalse(status["active"])
            events = [json.loads(line) for line in self.events.read_text().splitlines()]
            self.assertEqual(
                [item["stage"] for item in events], ["controller", "export", "quality"]
            )
            self.assertTrue(all(item["session_active"] for item in events))
            supervisor = status["supervisor"]
            self.assertEqual(events[0]["process_session"], supervisor["child_pid"])
            self.assertEqual(supervisor["child_returncode"], 3)
        finally:
            self.gate.touch()
            for process in processes:
                if process.poll() is None:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.wait(timeout=5)


if __name__ == "__main__":
    unittest.main()
