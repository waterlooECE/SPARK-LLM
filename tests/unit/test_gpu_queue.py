"""Exercise allocation supervision and durable queue outcomes without a GPU."""

import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
import uuid

from spark_llm_summarization.execution.queued_job import publish, supervise
from spark_llm_summarization.experiments import gpu_queue
from spark_llm_summarization.experiments.bundles import (
    create_bundle,
    extract_bundle,
    verify_bundle,
)


class QueuedAllocationTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="queued allocation ")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        config = self.root / "config.json"
        config.write_text("{}")
        self.request = dict(
            format_version=1,
            token=str(uuid.uuid4()),
            cwd=str(self.root),
            command=[
                sys.executable,
                "-c",
                "from pathlib import Path; Path('ran').write_text('once')",
            ],
            environment={},
            services=[],
            ports=[],
            config_path=str(config),
            config_sha256=hashlib.sha256(config.read_bytes()).hexdigest(),
        )
        self.path = self.root / "request.json"

    def execute(self):
        publish(self.path, self.request)
        return supervise(self.path)

    def test_success_and_duplicate_delivery_execute_only_once(self):
        self.assertEqual(self.execute(), 0)
        (self.root / "ran").write_text("unchanged")

        self.assertEqual(supervise(self.path), 0)
        self.assertEqual((self.root / "ran").read_text(), "unchanged")
        finish = json.loads((self.root / "finish.json").read_text())
        self.assertTrue(finish["cleanup_complete"])
        self.assertEqual(finish["token"], self.request["token"])

    def test_request_needs_only_execution_inputs(self):
        self.assertEqual(self.execute(), 0)
        self.assertTrue((self.root / "ran").exists())

    def test_active_duplicate_and_stale_start_never_launch(self):
        publish(self.path, self.request)
        with (self.root / "execution.lock").open("a+") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.assertEqual(supervise(self.path), 0)

        self.assertFalse((self.root / "ran").exists())
        publish(self.root / "start.json", dict(pid=123))
        with self.assertRaisesRegex(RuntimeError, "Stale allocation"):
            supervise(self.path)

        self.assertFalse((self.root / "ran").exists())

    def test_config_mutation_and_prestart_cancellation_do_not_run_application(self):
        (self.root / "config.json").write_text('{"changed":true}')
        self.assertEqual(self.execute(), 1)
        self.assertFalse((self.root / "ran").exists())
        self.assertIn("configuration changed", (self.root / "finish.json").read_text())

    def test_queued_cancellation_is_honoured_before_any_service(self):
        publish(self.root / "cancel.json", dict(reason="test"))
        self.assertEqual(self.execute(), 130)
        self.assertFalse((self.root / "ran").exists())
        self.assertTrue(
            json.loads((self.root / "finish.json").read_text())["cleanup_complete"]
        )

    def cancel_when_ready(self):
        def cancel():
            startup = time.monotonic() + 10
            while not (self.root / "ready").exists() and time.monotonic() < startup:
                time.sleep(0.01)

            publish(self.root / "cancel.json", dict(reason="test cancellation"))

        thread = threading.Thread(target=cancel, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 10)

    def test_cancellation_stops_process_and_retains_its_log(self):
        self.request["command"] = [
            sys.executable,
            "-u",
            "-c",
            "import os,time\nfrom pathlib import Path\n"
            "print(os.getpid(),flush=True)\nPath('ready').touch()\ntime.sleep(60)\n",
        ]
        self.cancel_when_ready()
        self.assertEqual(self.execute(), 130)
        pid = int((self.root / "application.log").read_text())
        with self.assertRaises(ProcessLookupError):
            os.kill(pid, 0)

        finish = json.loads((self.root / "finish.json").read_text())
        self.assertTrue(finish["cleanup_complete"])
        self.assertIn("cancelled", finish["error"])

    def test_cancellation_keeps_the_final_shutdown_message(self):
        program = (
            "import signal,time\nfrom pathlib import Path\n"
            "def stop(*args):\n"
            "    time.sleep(0.3)\n"
            "    print('stopped',flush=True)\n"
            "    raise SystemExit(0)\n"
            "signal.signal(signal.SIGTERM,stop)\n"
            "print('ready',flush=True)\nPath('ready').touch()\n"
            "time.sleep(60)\n"
        )
        self.request["command"] = [sys.executable, "-u", "-c", program]
        self.cancel_when_ready()
        self.assertEqual(self.execute(), 130)
        self.assertEqual(
            (self.root / "application.log").read_text(), "ready\nstopped\n"
        )

    @unittest.skipUnless(sys.platform == "linux", "Linux ownership scan")
    def test_cancellation_cleans_detached_descendant_without_touching_unrelated_process(
        self,
    ):
        unrelated = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(60)"]
        )

        def stop_unrelated():
            if unrelated.poll() is None:
                unrelated.kill()

            unrelated.wait()

        self.addCleanup(stop_unrelated)
        program = (
            "import subprocess,sys,time\nfrom pathlib import Path\n"
            "p=subprocess.Popen([sys.executable,'-c','import time; time.sleep(60)'],start_new_session=True)\n"
            "print(p.pid,flush=True)\nPath('ready').touch()\ntime.sleep(60)\n"
        )
        self.request["command"] = [sys.executable, "-u", "-c", program]
        self.cancel_when_ready()
        self.assertEqual(self.execute(), 130)
        self.assertEqual(gpu_queue.wait_for_finish(self.root, str(uuid.uuid4())), 130)
        self.assertIsNone(unrelated.poll())

    def test_failure_and_queue_metadata_survive_bundle_collection(self):
        self.request["command"] = [sys.executable, "-c", "raise SystemExit(7)"]
        self.assertEqual(self.execute(), 7)
        with tempfile.TemporaryDirectory() as temporary:
            archive = Path(temporary) / "attempt.tar.gz"
            restored = Path(temporary) / "restored"
            create_bundle(self.root, archive)
            extract_bundle(archive, restored)
            verify_bundle(archive, directory=restored)
            self.assertEqual(
                (restored / "finish.json").read_bytes(),
                (self.root / "finish.json").read_bytes(),
            )

    def test_scheduler_success_without_wrapper_finish_is_not_success(self):
        with patch.object(
            gpu_queue, "task_state", return_value=dict(state="SUCCESS", detail="0")
        ):
            with self.assertRaisesRegex(RuntimeError, "without a wrapper finish"):
                gpu_queue.wait_for_finish(self.root, str(uuid.uuid4()), poll_seconds=0)

    def test_incomplete_cleanup_stops_before_querying_scheduler(self):
        publish(self.path, self.request)
        publish(
            self.root / "finish.json",
            dict(token=self.request["token"], exit_code=0, cleanup_complete=False),
        )
        with patch.object(gpu_queue, "task_state") as state:
            with self.assertRaisesRegex(RuntimeError, "cleanup proof"):
                gpu_queue.wait_for_finish(self.root, str(uuid.uuid4()))

        state.assert_not_called()

    def test_submission_failure_does_not_retry_or_enter_polling(self):
        output = self.root / "attempt/result"
        output.parent.mkdir()
        with (
            patch.object(gpu_queue, "build_request", return_value=self.request),
            patch.object(
                gpu_queue.subprocess,
                "run",
                return_value=subprocess.CompletedProcess([], 1),
            ) as submit,
            patch.object(gpu_queue, "wait_for_finish") as wait,
        ):
            with self.assertRaisesRegex(RuntimeError, "uncertain"):
                gpu_queue.queued_executor(
                    ["python", "--output", str(output)],
                    cwd=self.root,
                    env={},
                    log=io.StringIO(),
                )

        self.assertEqual(submit.call_count, 1)
        wait.assert_not_called()
        self.assertEqual(
            json.loads((output.parent / "queue/submission.json").read_text())["state"],
            "submitting",
        )

    def test_prior_unclean_allocation_blocks_a_new_attempt(self):
        queue = self.root / "attempts/run/attempt-0001/queue"
        queue.mkdir(parents=True)
        publish(queue / "request.json", self.request)
        with self.assertRaisesRegex(ValueError, "needs recovery"):
            gpu_queue.require_clean_attempts(self.root)

        publish(
            queue / "finish.json",
            dict(cleanup_complete=True, token=self.request["token"]),
        )
        gpu_queue.require_clean_attempts(self.root)

    def test_explicit_cancel_of_uncertain_submission_prevents_late_delivery(self):
        publish(self.path, self.request)
        publish(self.root / "submission.json", dict(state="submitting"))

        outcome = gpu_queue.cancel_allocation(self.root)
        self.assertEqual(outcome["exit_code"], 130)
        self.assertTrue(outcome["cleanup_complete"])
        self.assertEqual(supervise(self.path), 130)
        self.assertFalse((self.root / "ran").exists())

    def test_build_request_preserves_scientific_command_and_creates_private_services(
        self,
    ):
        from spark_llm_summarization.config import load_config

        config = load_config(
            Path(__file__).resolve().parents[2] / "configs/nebula.toml"
        )
        config["spark"]["worker_python"] = sys.executable
        config_path = self.root / "resolved-config.json"
        publish(config_path, config)
        command = [
            sys.executable,
            "submit_cluster.py",
            "--config",
            str(config_path),
            "--expected-assignments",
            "assignments.json",
            "--output",
            "result",
        ]

        request = gpu_queue.build_request(
            command,
            self.root,
            {"PYTHONPATH": "frozen/src", "SECRET": "omit"},
            self.root,
        )

        self.assertEqual(request["command"], command)
        self.assertNotIn("timeout_seconds", request)
        self.assertEqual(request["environment"]["PYTHONPATH"], "frozen/src")
        self.assertNotIn("SECRET", request["environment"])
        self.assertEqual(len(request["services"]), 2)
        self.assertTrue(request["services"][1]["require_worker"])
        self.assertIn("--cores", request["services"][1]["command"])

    def test_backend_completion_race_uses_the_new_durable_finish(self):
        publish(self.path, self.request)

        def finish_while_polling(_):
            publish(
                self.root / "finish.json",
                dict(token=self.request["token"], exit_code=1, cleanup_complete=True),
            )
            return dict(state="FAILURE", detail="application exit 1")

        with patch.object(gpu_queue, "task_state", side_effect=finish_while_polling):
            self.assertEqual(
                gpu_queue.wait_for_finish(self.root, str(uuid.uuid4()), poll_seconds=0),
                1,
            )

    def test_port_probe_still_rejects_an_active_listener(self):
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            self.request["ports"] = [listener.getsockname()[1]]
            self.assertEqual(self.execute(), 1)

        self.assertFalse((self.root / "ran").exists())

    @unittest.skipUnless(sys.platform == "linux", "Linux TCP TIME_WAIT semantics")
    def test_recently_closed_service_port_can_be_reused(self):
        with socket.socket() as listener:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            port = listener.getsockname()[1]
            with socket.create_connection(("127.0.0.1", port)) as client:
                connection, _ = listener.accept()
                connection.close()
                self.assertEqual(client.recv(1), b"")

        with socket.socket() as probe:
            with self.assertRaises(OSError):
                probe.bind(("127.0.0.1", port))

        self.request["ports"] = [port]
        self.assertEqual(self.execute(), 0)


if __name__ == "__main__":
    unittest.main()
