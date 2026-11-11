"""Resume only after an idle pool, without repeating completed experiment work."""

from contextlib import redirect_stdout
from copy import deepcopy
import io
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from spark_llm_summarization.artifacts import read_json
from spark_llm_summarization.experiments.analysis import summarize_campaign
from spark_llm_summarization.experiments.runner import load_campaign
from spark_llm_summarization.experiments.study import (
    PoolBusy,
    StudySSH,
    WorkerRuntimeUnavailable,
    run_study,
)
from spark_llm_summarization.experiments.study_remote import (
    probe,
    worker_jvm_runtime,
    worker_runtime,
)
from tests.fixtures.campaigns import CampaignFixture
from tests.unit.test_study_controller import LocalTransport


class PoolProbeTests(unittest.TestCase):
    def test_occupancy_and_runtime_wait_but_changed_workers_remain_fatal(self):
        config = dict(
            execution=dict(gpu_workers=2),
            runtime=dict(packages={"torch": "test-build"}),
            spark=dict(
                driver_host="master.example",
                master_ui="http://master.example:8080",
                worker_python="/worker/python",
                expected_hosts=["master", "worker"],
            ),
        )
        records = {
            "master": dict(
                host="master",
                gpu_applications="",
                active_applications=[],
                runtime=dict(ok=True),
                workers=[
                    dict(host=host, state="ALIVE", cores_used=0)
                    for host in ("master", "worker")
                ],
            ),
            "worker": dict(host="worker", gpu_applications="", runtime=dict(ok=True)),
        }
        connection = StudySSH("account@master.example", "/study", "/driver/python")
        for kind in ("gpu", "spark", "changed_workers", "runtime"):
            with self.subTest(kind=kind):
                current = deepcopy(records)
                if kind == "spark":
                    current["master"]["active_applications"] = ["other-job"]
                elif kind != "runtime":
                    current["worker"]["gpu_applications"] = "123, other-model, 4000 MiB"

                if kind == "runtime":
                    current["worker"]["runtime"] = dict(ok=False, error="missing torch")

                if kind == "changed_workers":
                    current["master"]["workers"][1]["state"] = "DEAD"

                def probe(operation, campaign, **fields):
                    hostname = fields["server"].split("@")[1].split(".")[0]
                    return current[hostname]

                with patch.object(connection, "request", side_effect=probe):
                    with self.assertRaises(RuntimeError) as failure:
                        connection.require_idle(config)

                if kind == "changed_workers":
                    self.assertNotIsInstance(failure.exception, PoolBusy)
                    self.assertIn("pool changed", str(failure.exception))
                elif kind == "runtime":
                    self.assertIsInstance(failure.exception, WorkerRuntimeUnavailable)
                    self.assertIn("worker", str(failure.exception))
                else:
                    self.assertIsInstance(failure.exception, PoolBusy)
                    self.assertEqual(len(failure.exception.records), 2)


class WorkerRuntimeProbeTests(unittest.TestCase):
    def test_missing_transitive_dependency_is_reported_before_inference(self):
        failed = subprocess.CompletedProcess(
            [], 1, stdout="", stderr="ModuleNotFoundError: typing_extensions"
        )
        with patch(
            "spark_llm_summarization.experiments.study_remote.subprocess.run",
            return_value=failed,
        ):
            result = worker_runtime({"torch": "2.6.0+cu124"})

        self.assertFalse(result["ok"])
        self.assertIn("typing_extensions", result["error"])

    def test_import_success_still_requires_the_frozen_package_versions(self):
        completed = subprocess.CompletedProcess(
            [], 0, stdout='{"torch": "different-build"}', stderr=""
        )
        with patch(
            "spark_llm_summarization.experiments.study_remote.subprocess.run",
            return_value=completed,
        ):
            result = worker_runtime({"torch": "2.6.0+cu124"})

        self.assertFalse(result["ok"])
        self.assertEqual(result["packages"], {"torch": "different-build"})


class WorkerJvmProbeTests(unittest.TestCase):
    def test_current_replaced_and_unreadable_worker_mappings(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            java_home = root / "java"
            library = java_home / "lib/server/libjvm.so"
            library.parent.mkdir(parents=True)
            library.write_bytes(b"current JVM")
            process = root / "proc/101"
            process.mkdir(parents=True)
            master = "spark://master:17377"
            arguments = [
                str(java_home / "bin/java"),
                "org.apache.spark.deploy.worker.Worker",
                master,
            ]
            (process / "cmdline").write_bytes("\0".join(arguments).encode())
            mapping = f"1000-2000 r-xp 0 00:01 {library.stat().st_ino} {library}"

            for kind in ("current", "replaced", "changed_inode", "unreadable"):
                with self.subTest(kind=kind):
                    path = process / "maps"
                    if path.exists():
                        path.unlink()

                    if kind == "unreadable":
                        path.mkdir()
                    elif kind == "replaced":
                        path.write_text(mapping + " (deleted)\n")
                    elif kind == "changed_inode":
                        path.write_text(mapping.replace(str(library.stat().st_ino), "0"))
                    else:
                        path.write_text(mapping + "\n")

                    result = worker_jvm_runtime(
                        str(java_home), master, proc_root=root / "proc"
                    )

                    self.assertEqual(result["ok"], kind == "current")
                    self.assertEqual(result["workers"][0]["pid"], 101)
                    self.assertEqual(bool(result["errors"]), kind != "current")
                    if kind == "unreadable":
                        path.rmdir()

            result = worker_jvm_runtime(
                str(java_home), "spark://other-pool:17377", proc_root=root / "proc"
            )
            self.assertFalse(result["ok"])
            self.assertEqual(result["workers"], [])

    def test_stale_jvm_blocks_admission_despite_healthy_python_packages(self):
        jvm = dict(ok=False, errors=["Worker uses replaced Java files"])
        with (
            patch(
                "spark_llm_summarization.experiments.study_remote.socket.gethostname",
                return_value="worker",
            ),
            patch(
                "spark_llm_summarization.experiments.study_remote.subprocess.check_output",
                return_value="",
            ),
            patch(
                "spark_llm_summarization.experiments.study_remote.worker_runtime",
                return_value=dict(ok=True),
            ),
            patch(
                "spark_llm_summarization.experiments.study_remote.worker_jvm_runtime",
                return_value=jvm,
            ),
        ):
            result = probe(dict(
                driver_host="master", runtime_packages={},
                java_home="/java", master="spark://master:17377",
            ))

        self.assertFalse(result["runtime"]["ok"])
        self.assertEqual(result["runtime"]["jvm"], jvm)


class PoolWaitTests(CampaignFixture, unittest.TestCase):
    def setUp(self):
        super().setUp()
        _, self.plan = self.freeze(
            purpose="benchmark",
            name="principal",
            conditions=[
                dict(
                    id="baseline",
                    manifest=str(self.evaluation),
                    gpu_workers=1,
                    partition_policy="equal_count",
                )
            ],
        )
        self.local, self.remote = self.root / "local", self.root / "remote"
        for destination in (self.local, self.remote):
            destination.mkdir()
            shutil.copytree(self.root / "principal", destination / "principal")

        self.transport = LocalTransport(self.remote, self.successful_executor)
        self.busy = PoolBusy(
            "A GPU is occupied before submission",
            [dict(host="test-worker", gpu_applications="123, other-model, 4000 MiB")],
        )

    def execute(self, **options):
        def report(study, campaign, *, full_audit=False):
            return dict(
                plan=load_campaign(study / campaign),
                report=summarize_campaign(study / campaign),
            )

        with (
            patch(
                "spark_llm_summarization.experiments.study.frozen_report",
                side_effect=report,
            ),
            redirect_stdout(io.StringIO()),
        ):
            run_study(self.local, self.transport, campaigns=["principal"], **options)

    def test_busy_pool_waits_then_finishes_without_duplicate_attempts(self):
        ready = self.transport.require_idle
        calls = [0]
        waits = []

        def probe(config):
            calls[0] += 1
            if calls[0] <= 2:
                raise self.busy

            return ready(config)

        def wait(seconds):
            status = read_json(self.local / "status.json")
            self.assertEqual(status["state"], "running")
            self.assertEqual(status["phase"], "waiting_for_pool")
            self.assertIsNone(status["current_run"])
            self.assertEqual(status["next_run"], self.plan["order"][0]["run_id"])
            self.assertEqual(status["pool_wait"]["hosts"], self.busy.records)
            self.assertEqual(self.calls, [])
            self.assertFalse((self.remote / "principal/attempts").exists())
            waits.append(seconds)

        with (
            patch.object(self.transport, "require_idle", side_effect=probe),
            patch(
                "spark_llm_summarization.experiments.study.time.sleep", side_effect=wait
            ),
        ):
            self.execute()

        self.assertEqual(waits, [30, 30])
        self.assertEqual(len(self.calls), 3)
        status = read_json(self.local / "status.json")
        self.assertEqual(status["state"], "study_complete")
        self.assertIsNone(status["pool_wait"])
        self.execute()
        self.assertEqual(len(self.calls), 3)
        for path in (self.remote / "principal/attempts").iterdir():
            self.assertEqual(len(list(path.glob("attempt-*"))), 1)

    def test_a_probe_error_stops_without_waiting_or_submitting(self):
        with (
            patch.object(
                self.transport, "require_idle", side_effect=RuntimeError("SSH failed")
            ),
            patch("spark_llm_summarization.experiments.study.time.sleep") as wait,
        ):
            with self.assertRaisesRegex(RuntimeError, "SSH failed"):
                self.execute()

        wait.assert_not_called()
        self.assertEqual(self.calls, [])
        self.assertEqual(
            read_json(self.local / "status.json")["state"], "stopped_error"
        )

    def test_worker_runtime_recovery_resumes_without_creating_a_failed_attempt(self):
        ready = self.transport.require_idle
        unavailable = WorkerRuntimeUnavailable(
            "Missing inference dependency", [dict(host="worker", runtime=dict(ok=False))]
        )
        probes = [0]

        def probe(config):
            probes[0] += 1
            if probes[0] == 1:
                raise unavailable

            return ready(config)

        def wait(seconds):
            status = read_json(self.local / "status.json")
            self.assertEqual(status["phase"], "waiting_for_worker_runtime")
            self.assertEqual(status["pool_wait"]["hosts"], unavailable.records)
            self.assertEqual(self.calls, [])
            self.assertFalse((self.remote / "principal/attempts").exists())

        with (
            patch.object(self.transport, "require_idle", side_effect=probe),
            patch("spark_llm_summarization.experiments.study.time.sleep", side_effect=wait),
        ):
            self.execute()

        self.assertEqual(len(self.calls), 3)
        self.assertEqual(
            read_json(self.local / "status.json")["state"], "study_complete"
        )

    def test_waiting_still_honors_the_existing_session_deadline(self):
        clock = [0.0]

        def wait(seconds):
            clock[0] = 4000

        with (
            patch.object(self.transport, "require_idle", side_effect=self.busy),
            patch(
                "spark_llm_summarization.experiments.study.time.monotonic",
                side_effect=lambda: clock[0],
            ),
            patch(
                "spark_llm_summarization.experiments.study.time.sleep", side_effect=wait
            ),
        ):
            self.execute(max_hours=1)

        self.assertEqual(self.calls, [])
        self.assertEqual(
            read_json(self.local / "status.json")["state"], "time_budget_reached"
        )

    def test_interrupting_a_wait_starts_no_job(self):
        with (
            patch.object(self.transport, "require_idle", side_effect=self.busy),
            patch(
                "spark_llm_summarization.experiments.study.time.sleep",
                side_effect=KeyboardInterrupt,
            ),
        ):
            with self.assertRaises(KeyboardInterrupt):
                self.execute()

        self.assertEqual(self.calls, [])
        self.assertEqual(
            read_json(self.local / "status.json")["state"], "stopped_error"
        )
