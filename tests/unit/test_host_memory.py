from dataclasses import asdict
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from spark_llm_summarization.execution.chunks import (
    _chunks,
    _merges,
    execute_independent,
)
from spark_llm_summarization.execution.documents import (
    _execute_partition,
    execute_documents,
)
from spark_llm_summarization.measurement.host_memory import (
    HostMemoryRecorder,
    driver_memory_boundary,
    process_memory_checkpoint,
)
from spark_llm_summarization.measurement.traces import (
    create_session,
    read_events,
    validate_call_traces,
)


ROOT = Path(__file__).resolve().parents[2]


class HostMemoryTests(unittest.TestCase):
    def test_real_allocation_records_nondecreasing_lifetime_rss_in_bytes(self):
        script = """
import json
from spark_llm_summarization.measurement.host_memory import process_memory_checkpoint

before = process_memory_checkpoint("before", scope="driver_python")

payload = bytearray(64 * 1024 * 1024)
for offset in range(0, len(payload), 4096):
    payload[offset] = 1

after = process_memory_checkpoint("after", scope="driver_python")
print(json.dumps([before, after]))
"""
        environment = os.environ.copy()
        environment["PYTHONPATH"] = str(ROOT / "src")
        completed = subprocess.run(
            [sys.executable, "-c", script],
            env=environment,
            check=True,
            capture_output=True,
            text=True,
        )
        before, after = json.loads(completed.stdout)

        self.assertEqual(before["status"], "available")
        self.assertEqual(after["status"], "available")
        self.assertEqual(before["pid"], after["pid"])
        self.assertLess(before["monotonic_ns"], after["monotonic_ns"])
        self.assertGreaterEqual(
            after["process_lifetime_max_rss_bytes"],
            before["process_lifetime_max_rss_bytes"],
        )
        self.assertGreaterEqual(
            after["process_lifetime_max_rss_bytes"], 32 * 1024 * 1024
        )

    def test_lifetime_rss_checkpoints_preserve_flat_readings_before_a_new_peak(self):
        readings = [
            SimpleNamespace(ru_maxrss=maximum_kib)
            for maximum_kib in (65536, 65536, 98304)
        ]

        with (
            patch("sys.platform", "linux"),
            patch("resource.getrusage", side_effect=readings),
        ):
            checkpoints = [
                process_memory_checkpoint(name, scope="driver_python")
                for name in ("before", "unchanged", "new_peak")
            ]

        self.assertTrue(
            all(checkpoint["status"] == "available" for checkpoint in checkpoints)
        )
        self.assertEqual(
            [
                checkpoint["process_lifetime_max_rss_bytes"]
                for checkpoint in checkpoints
            ],
            [64 * 1024 * 1024, 64 * 1024 * 1024, 96 * 1024 * 1024],
        )

    def test_linux_and_macos_units_and_unavailable_readings_are_explicit(self):
        for platform, expected in (("linux", 1024 * 2048), ("darwin", 2048)):
            with (
                self.subTest(platform=platform),
                patch("sys.platform", platform),
                patch(
                    "resource.getrusage", return_value=SimpleNamespace(ru_maxrss=2048)
                ),
            ):
                checkpoint = process_memory_checkpoint("test", scope="driver_python")

            self.assertEqual(checkpoint["process_lifetime_max_rss_bytes"], expected)

        with patch("resource.getrusage", side_effect=OSError("unavailable")):
            checkpoint = process_memory_checkpoint("test", scope="worker_python")

        self.assertEqual(checkpoint["status"], "unavailable")
        self.assertIsNone(checkpoint["process_lifetime_max_rss_bytes"])
        self.assertEqual(checkpoint["reason"], "unavailable")

    def test_failed_boundary_keeps_original_error_and_serializable_checkpoint(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "host-memory.json"
            recorder = HostMemoryRecorder(path)

            with self.assertRaisesRegex(RuntimeError, "serialization failed"):
                with driver_memory_boundary(recorder, "collect"):
                    raise RuntimeError("serialization failed")

            report = json.loads(path.read_text())
            checkpoints = report["driver_checkpoints"]

            self.assertEqual(
                [checkpoint["checkpoint"] for checkpoint in checkpoints],
                ["before_collect", "after_collect"],
            )
            self.assertEqual(checkpoints[-1]["outcome"], "failed")
            self.assertEqual(report["unavailable"]["driver_jvm"], "Not measured.")
            self.assertEqual(report["unavailable"]["executor_jvm"], "Not measured.")
            self.assertFalse(list(path.parent.glob("*.tmp")))


class SparkHostMemoryTests(unittest.TestCase):
    def task(self):
        return {
            "host": "worker",
            "pid": os.getpid(),
            "partition_id": 0,
            "stage_id": 1,
            "task_attempt_id": 2,
            "attempt_number": 0,
            "gpu_addresses": ["GPU-example"],
        }

    def test_worker_checkpoints_cover_both_policies_without_changing_results(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            session = create_session(directory, sample_interval_seconds=1.0)
            task = self.task()
            invocations = (
                (
                    "documents",
                    _execute_partition,
                    dict(memberships={0: ()}, trace_session=session),
                ),
                (
                    "chunks",
                    _chunks,
                    dict(expected={0: ()}, document_order={}, session=session),
                ),
                (
                    "chunks",
                    _merges,
                    dict(memberships={0: ()}, session=session),
                ),
            )

            for module, operation, options in invocations:
                with patch(
                    f"spark_llm_summarization.execution.{module}.task_identity",
                    return_value=task,
                ):
                    results = tuple(
                        operation(0, iter(()), config={}, replicas={}, plans={}, **options)
                    )

                self.assertEqual(len(results), 1)
                serialized = json.loads(json.dumps(asdict(results[0])))
                self.assertEqual(serialized["document_ids"], [])
                self.assertNotIn("host_memory", serialized)

            events = read_events(session)
            recorder = HostMemoryRecorder(directory / "host-memory.json")
            recorder.record_workers(events)
            workers = json.loads(recorder.path.read_text())["worker_records"]

            self.assertEqual(workers["status"], "collected")
            self.assertEqual(len(workers["checkpoints"]), 6)
            self.assertEqual(
                {event["memory"]["scope"] for event in workers["checkpoints"]},
                {"worker_python"},
            )
            self.assertTrue(
                all(event["task"] == task for event in workers["checkpoints"])
            )
            self.assertEqual(validate_call_traces(events, {}), {})

    def test_worker_input_failure_retains_after_checkpoint(self):
        def broken_input():
            raise RuntimeError("input deserialization failed")
            yield

        with tempfile.TemporaryDirectory() as temporary:
            session = create_session(Path(temporary), sample_interval_seconds=1.0)

            with (
                patch(
                    "spark_llm_summarization.execution.documents.task_identity",
                    return_value=self.task(),
                ),
                self.assertRaisesRegex(RuntimeError, "input deserialization failed"),
            ):
                tuple(
                    _execute_partition(
                        0,
                        broken_input(),
                        config={},
                        memberships={0: ()},
                        plans={},
                        replicas={},
                        trace_session=session,
                    )
                )

            checkpoints = [
                event
                for event in read_events(session)
                if event["event"] == "host_memory_checkpoint"
            ]

            self.assertEqual(len(checkpoints), 2)
            self.assertEqual(checkpoints[-1]["outcome"], "failed")

    def test_collect_checkpoints_surround_driver_materialization_and_failure(self):
        for fail in (False, True):
            with self.subTest(fail=fail), tempfile.TemporaryDirectory() as temporary:
                recorder = HostMemoryRecorder(Path(temporary) / "host-memory.json")
                context = Mock()
                result_rdd = (
                    context.parallelize.return_value.partitionBy.return_value
                    .mapPartitionsWithIndex.return_value
                )

                def collect():
                    names = [
                        checkpoint["checkpoint"]
                        for checkpoint in recorder.report["driver_checkpoints"]
                    ]
                    self.assertEqual(names[-1], "before_document_collect")

                    if fail:
                        raise RuntimeError("collect failed")

                    return []

                result_rdd.collect.side_effect = collect
                with (
                    patch(
                        "spark_llm_summarization.execution.documents.validate_spark_configuration"
                    ),
                    patch(
                        "spark_llm_summarization.execution.documents.validate_partition_results"
                    ),
                ):
                    arguments = (
                        context,
                        (),
                        (),
                        {},
                        {"execution": {"partitions": 1}},
                        {"replicas": []},
                    )

                    if fail:
                        with self.assertRaisesRegex(RuntimeError, "collect failed"):
                            execute_documents(*arguments, host_memory=recorder)
                    else:
                        self.assertEqual(
                            execute_documents(*arguments, host_memory=recorder), ()
                        )
                        result_rdd.collect.side_effect = None
                        result_rdd.collect.return_value = []
                        self.assertEqual(execute_documents(*arguments), ())

                final = recorder.report["driver_checkpoints"][-1]
                self.assertEqual(final["checkpoint"], "after_document_collect")
                self.assertEqual(final["outcome"], "failed" if fail else "completed")

    def test_independent_collect_failure_keeps_memory_evidence_and_unpersists(self):
        with tempfile.TemporaryDirectory() as temporary:
            recorder = HostMemoryRecorder(Path(temporary) / "host-memory.json")
            context = Mock()
            cached = (
                context.parallelize.return_value.partitionBy.return_value
                .mapPartitionsWithIndex.return_value.persist.return_value
            )
            cached.collect.return_value = []
            merge_rdd = (
                cached.flatMap.return_value.partitionBy.return_value
                .mapPartitionsWithIndex.return_value
            )
            merge_rdd.collect.side_effect = RuntimeError("merge collect failed")

            with (
                patch(
                    "spark_llm_summarization.execution.chunks.validate_spark_configuration"
                ),
                self.assertRaisesRegex(RuntimeError, "merge collect failed"),
            ):
                execute_independent(
                    context,
                    (),
                    (),
                    {},
                    {"execution": {"partitions": 1}},
                    {"replicas": []},
                    host_memory=recorder,
                )

            cached.unpersist.assert_called_once()
            checkpoints = recorder.report["driver_checkpoints"]
            self.assertEqual(
                [entry["checkpoint"] for entry in checkpoints],
                [
                    "before_independent_rdd_construction",
                    "after_independent_rdd_construction",
                    "before_independent_chunk_collect",
                    "after_independent_chunk_collect",
                    "before_independent_merge_collect",
                    "after_independent_merge_collect",
                ],
            )
            self.assertEqual(checkpoints[-1]["outcome"], "failed")


if __name__ == "__main__":
    unittest.main()
