from copy import deepcopy
from dataclasses import asdict
import json
from pathlib import Path
import tempfile
import unittest
import os
import subprocess
import sys
import time

from spark_llm_summarization.execution.spark import share_task_files_with_driver
from spark_llm_summarization.measurement.metrics import (
    build_metrics,
    duration_summary,
    interval_union_ns,
)
from spark_llm_summarization.measurement.traces import (
    DocumentTrace,
    EventTrace,
    create_session,
    probe_shared_directory,
    read_events,
    stop_gpu_sampling,
    validate_call_traces,
)
from spark_llm_summarization.summarization.merge import build_merge_plan
from spark_llm_summarization.models import (
    ChunkSummary,
    SummaryPayload,
    TokenizedDocument,
)
from spark_llm_summarization.measurement.quality import (
    export_review,
    score_summaries,
    select_review_documents,
)
from spark_llm_summarization.summarization.workflow import summarize_document


class MeasuredBackend:
    merge_fan_in = 2
    max_new_tokens = 256
    on_event = None
    fail = False

    def generate(self, stage, size):
        self.on_event(
            "request_prepared",
            dict(
                stage=stage,
                payload_input_tokens=size,
                prompt_tokens=5,
                input_tokens=size + 5,
                separator_tokens=1,
                batch_width=1,
                padding_tokens=0,
                eos_inactive_slots=0,
            ),
        )
        self.on_event("gpu_execution_started", {})

        if self.fail:
            raise RuntimeError("simulated CUDA failure")

        self.on_event(
            "gpu_execution_finished",
            dict(
                generation_seconds=0.001,
                peak_allocated_bytes=100,
                peak_reserved_bytes=200,
            ),
        )
        self.on_event(
            "output_available",
            dict(
                generated_tokens=2,
                payload_tokens=1,
                eos_reached=True,
                hit_token_cap=False,
            ),
        )

        return SummaryPayload("summary", (20,))

    def summarize_chunk(self, chunk):
        result = self.generate("chunk", len(chunk.token_ids))

        return ChunkSummary(
            chunk.document_id, chunk.chunk_id, result.summary, result.token_ids
        )

    def summarize_merge(self, summaries):
        return self.generate(
            "merge", sum(len(s.token_ids) for s in summaries) + len(summaries) - 1
        )


class TraceTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.output = Path(self.temporary.name)
        self.session = create_session(self.output, sample_interval_seconds=1.0)
        self.task = dict(
            stage_id=3, partition_id=0, task_attempt_id=7, attempt_number=0
        )
        self.trace = EventTrace(self.session, scope="document", task=self.task)
        self.plan = build_merge_plan("report", 3, fan_in=2)

    def run_document(self, backend=None):
        return summarize_document(
            TokenizedDocument("report", (10,) * 5),
            backend or MeasuredBackend(),
            max_source_tokens=2,
            plan=self.plan,
            trace=DocumentTrace(self.trace, self.plan),
        )

    def validate(self, events):
        return validate_call_traces(
            events,
            {"report": self.plan},
            source_token_counts={"report": 5},
            chunk_source_tokens=2,
        )

    def test_exact_graph_tokens_and_distinct_ready_queue_gpu_times(self):
        self.run_document()
        calls = self.validate(read_events(self.session))

        self.assertEqual(len(calls), 5)
        second = calls["report/chunk:1"]

        self.assertLess(second["dependency_ready_ns"], second["queue_entry_ns"])
        root = calls[f"report/{self.plan.final_node_id}"]

        self.assertEqual(
            root["dependency_ready_ns"],
            max(calls[key]["output_available_ns"] for key in root["predecessor_ids"]),
        )
        self.assertTrue(
            all(c["gpu_start_ns"] <= c["gpu_end_ns"] for c in calls.values())
        )

    def test_missing_duplicate_changed_dependency_retry_and_timestamp_fail(self):
        self.run_document()
        original = read_events(self.session)
        completed = next(
            i for i, row in enumerate(original) if row["event"] == "call_completed"
        )
        variants = [
            original[:completed] + original[completed + 1 :],
            original + [original[completed]],
        ]

        for field, value in (
            ("predecessor_ids", ["report/unexpected"]),
            ("gpu_start_ns", -1),
        ):
            rows = deepcopy(original)
            rows[completed][field] = value
            variants.append(rows)

        rows = deepcopy(original)
        rows[completed]["task"]["attempt_number"] = 1
        variants.append(rows)
        rows = deepcopy(original)
        rows[completed]["statistics"]["payload_input_tokens"] = 1
        variants.append(rows)

        for rows in variants:
            with self.assertRaises(ValueError):
                self.validate(rows)

    def test_failure_is_flushed_and_cannot_pass_completeness(self):
        backend = MeasuredBackend()
        backend.fail = True

        with self.assertRaisesRegex(RuntimeError, "CUDA failure"):
            self.run_document(backend)

        rows = read_events(self.session)

        self.assertEqual(rows[-1]["event"], "call_failed")
        self.assertEqual(rows[-1]["error_type"], "RuntimeError")
        self.assertIsNone(backend.on_event)
        with self.assertRaises(ValueError):
            self.validate(rows)

    def test_shared_directory_probe_rejects_foreign_session(self):
        task = dict(host="worker", pid=123)
        name = probe_shared_directory(self.session, task)

        self.assertTrue((Path(self.session["directory"]) / "probes" / name).is_file())
        with self.assertRaises(RuntimeError):
            probe_shared_directory({**self.session, "run_id": "foreign"}, task)

    def use_executor_umask(self):
        """Match a Spark worker daemon with a private umask, then share task files."""
        previous = os.umask(0o077)
        self.addCleanup(os.umask, previous)
        share_task_files_with_driver()

    def assert_driver_readable(self, path):
        self.assertEqual(path.stat().st_mode & 0o777, 0o644, path.name)

    def test_executor_probe_and_trace_are_driver_readable_but_not_writable(self):
        self.use_executor_umask()

        self.trace.emit("worker_started")
        name = probe_shared_directory(self.session, dict(host="worker", pid=123))

        self.assert_driver_readable(self.trace.path)
        self.assert_driver_readable(Path(self.session["directory"]) / "probes" / name)

    def sampler_environment(self):
        executable = self.output / "nvidia-smi"
        executable.write_text("#!/bin/sh\nprintf 'GPU-test, 50, 100, 8192\\n'\n")
        executable.chmod(0o755)
        env = os.environ.copy()
        env["PATH"] = str(self.output) + os.pathsep + env["PATH"]
        env["PYTHONPATH"] = os.pathsep.join(sys.path)

        return env

    def test_sampler_survives_worker_exit_and_flushes_stop_acknowledgement(self):
        control = Path(self.session["directory"]) / "sampling-control"
        self.use_executor_umask()

        self.assertEqual(control.read_text().strip(), "running")
        self.session["sample_interval_seconds"] = 0.05
        script = (
            "import json,os,sys; from spark_llm_summarization.measurement.traces "
            "import start_gpu_sampler; start_gpu_sampler(json.loads(sys.argv[1])); os._exit(0)"
        )

        try:
            subprocess.run(
                [sys.executable, "-c", script, json.dumps(self.session)],
                env=self.sampler_environment(),
                check=True,
                timeout=10,
            )
            before = len(
                [e for e in read_events(self.session) if e["event"] == "gpu_sample"]
            )
            deadline = time.monotonic() + 5
            while (
                len(
                    [e for e in read_events(self.session) if e["event"] == "gpu_sample"]
                )
                <= before
            ):
                self.assertLess(
                    time.monotonic(), deadline, "Sampler stopped with its parent"
                )
                time.sleep(0.05)

            started = next(
                e for e in read_events(self.session) if e["event"] == "sampler_started"
            )

            self.assertNotEqual(started["pid"], started["owner_pid"])
            replica = dict(
                model_identity=dict(host=started["host"], pid=started["owner_pid"])
            )
            events = stop_gpu_sampling(self.session, [replica])
        finally:
            stop_gpu_sampling(self.session)

        self.assertEqual(control.read_text().strip(), "stop")
        self.assertTrue(any(e["event"] == "sampler_stopped" for e in events))
        self.assertFalse(any(e["event"] == "gpu_sample_error" for e in events))
        for path in (Path(self.session["directory"]) / "traces").iterdir():
            self.assert_driver_readable(path)

    def test_abandoned_sampler_expires_without_successful_stop_acknowledgement(self):
        script = (
            "import json,sys; from spark_llm_summarization.measurement.gpu_sampler "
            "import sample_gpu; sample_gpu(json.loads(sys.argv[1]), 123, lease_seconds=0.3)"
        )
        subprocess.run(
            [sys.executable, "-c", script, json.dumps(self.session)],
            env=self.sampler_environment(),
            check=True,
            timeout=10,
        )
        events = read_events(self.session)

        self.assertEqual(events[-1]["event"], "sampler_expired")
        self.assertFalse(any(e["event"] == "sampler_stopped" for e in events))

        with self.assertRaisesRegex(RuntimeError, "did not flush/stop"):
            stop_gpu_sampling(self.session, timeout_seconds=0.05)

    def test_stop_accepts_historical_sampler_identity(self):
        trace = EventTrace(self.session, scope="gpu_sampler")
        trace.emit("sampler_started")
        trace.emit("sampler_stopped")
        replica = dict(model_identity=dict(host=trace.host, pid=trace.pid))

        self.assertEqual(len(stop_gpu_sampling(self.session, [replica])), 2)

    def test_saved_native_events_join_and_metrics_reproduce(self):
        execution = self.run_document()
        events = read_events(self.session)
        start, finish = (
            events[0]["monotonic_ns"] - 10**6,
            events[-1]["monotonic_ns"] + 10**6,
        )
        self.task["host"], self.task["pid"] = self.trace.host, self.trace.pid

        for path in (Path(self.session["directory"]) / "traces").glob("*.jsonl"):
            rows = [json.loads(line) for line in path.read_text().splitlines()]
            for row in rows:
                row["task"] = self.task

            path.write_text("".join(json.dumps(row) + "\n" for row in rows))

        EventTrace(self.session, scope="gpu_sampler").emit(
            "gpu_sample", utilization_percent=50, memory_used_bytes=300
        )
        launch, finish_ms = start // 10**6, finish // 10**6 + 1
        native = [
            dict(
                Event="SparkListenerStageSubmitted",
                **{"Stage Info": {"Stage ID": 3, "Submission Time": launch - 1}},
            ),
            dict(
                Event="SparkListenerTaskEnd",
                **{
                    "Stage ID": 3,
                    "Task Info": {
                        "Task ID": 7,
                        "Attempt": 0,
                        "Launch Time": launch,
                        "Finish Time": finish_ms,
                    },
                    "Task End Reason": {"Reason": "Success"},
                    "Task Metrics": {"Executor Run Time": finish_ms - launch},
                },
            ),
            dict(Event="SparkListenerApplicationEnd"),
        ]
        (Path(self.session["directory"]) / "spark-events/events_1_test").write_text(
            "".join(json.dumps(r) + "\n" for r in native)
        )
        artifacts = {
            "resolved-config.json": {
                "execution": {"gpu_workers": 1},
                "chunking": {"max_source_tokens": 2},
                "model": {"precision": "float16"},
            },
            "accepted.json": {"document_count": 1, "source_tokens": 5},
            "plans.json": {"report": asdict(self.plan)},
            "timing.json": {
                "complete_job_seconds": 10,
                "phases": {},
                "start_wall_time_ns": 0,
                "finish_wall_time_ns": 10**10,
                "start_monotonic_ns": 0,
                "finish_monotonic_ns": 10**10,
            },
            "assignments.json": {
                "assignments": [{"document_id": "report", "source_token_count": 5}]
            },
            "partition-results.json": [
                dict(
                    task=self.task,
                    partition_id=0,
                    document_ids=["report"],
                    executions=[asdict(execution)],
                    started_monotonic_ns=start,
                    finished_monotonic_ns=finish,
                )
            ],
            "worker-pool.json": {
                "replicas": [
                    {
                        "model_identity": {"host": self.trace.host},
                        "warmup_measurements": [1],
                    }
                ]
            },
        }

        for name, value in artifacts.items():
            (self.output / name).write_text(json.dumps(value))

        session_path = self.output / "raw/session.json"
        session_path.write_text(
            json.dumps({**self.session, "directory": "/missing/original/cluster/path"})
        )
        result = build_metrics(self.output)

        self.assertEqual(result, build_metrics(self.output))
        self.assertEqual(result["documents_per_allocated_gpu_hour"], 360)
        self.assertEqual(result["source_tokens_per_second"], 0.5)
        self.assertEqual(result["work"]["chunk_calls"], 3)
        self.assertEqual(result["work"]["merge_calls"], 2)
        self.assertEqual(result["work"]["generated_tokens"], 10)
        self.assertTrue(result["host_clock_alignment"][self.trace.host]["consistent"])
        self.assertEqual(
            result["observed_completion_chain"]["terminal_document_id"], "report"
        )
        self.assertNotIn("p95_seconds", result["document_partition_tasks"])


class MetricTests(unittest.TestCase):
    def test_overlapping_intervals_and_task_percentile_threshold(self):
        self.assertEqual(interval_union_ns([(0, 4), (2, 8), (8, 9)]), 9)
        self.assertNotIn("p95_seconds", duration_summary([1] * 19))
        self.assertEqual(duration_summary(range(1, 21))["p95_seconds"], 19)

    def test_pinned_rouge_identity_disjoint_and_coverage(self):
        docs = [
            dict(document_id="a", reference_summary="The report found major risks.")
        ]
        same = score_summaries(
            docs, [dict(document_id="a", summary=docs[0]["reference_summary"])]
        )
        other = score_summaries(docs, [dict(document_id="a", summary="zebra elephant")])

        self.assertEqual(same["mean"]["fmeasure"], 1)
        self.assertEqual(other["mean"]["fmeasure"], 0)
        self.assertEqual(same["human_review_status"], "pending")
        with self.assertRaises(ValueError):
            score_summaries(docs, [])

    def test_preselection_and_blinded_mixed_export_have_no_condition_labels(self):
        ids = ["a", "b", "c"]

        self.assertEqual(
            select_review_documents(ids, count=2, seed=42),
            select_review_documents(ids[::-1], count=2, seed=42),
        )

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            runs = []
            for name in ("equal_count", "token_balanced"):
                run = root / name
                create_session(run, sample_interval_seconds=1.0)
                values = {
                    "accepted.json": {"success": True},
                    "review-selection.json": {"document_ids": ["a"]},
                    "corpus.json": [
                        dict(
                            document_id="a",
                            text="source report",
                            reference_summary="reference",
                        )
                    ],
                    "summaries.json": [
                        dict(document_id="a", summary="generated summary")
                    ],
                }
                for filename, value in values.items():
                    (run / filename).write_text(json.dumps(value))

                runs.append(run)

            reviewer = export_review(runs, root / "review")

            self.assertEqual(len(reviewer["cases"]), 2)
            text = json.dumps(reviewer)
            for forbidden in (
                "equal_count",
                "token_balanced",
                "run_id",
                "document_id",
                "runtime",
            ):
                self.assertNotIn(forbidden, text)

            self.assertTrue(
                all(c["factual_support"] is None for c in reviewer["cases"])
            )
            self.assertEqual(
                len(json.loads((root / "review/answer-key.json").read_text())["cases"]),
                2,
            )


if __name__ == "__main__":
    unittest.main()
