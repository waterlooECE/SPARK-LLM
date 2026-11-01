"""Synthetic complete raw artifacts with known stage costs; no GPU work."""

from dataclasses import asdict
import json
from pathlib import Path
from unittest.mock import patch

from spark_llm_summarization.artifacts import digest, fingerprint, write_new
from spark_llm_summarization.data.workloads import workload_statistics
from spark_llm_summarization.measurement.metrics import analyze_run
from spark_llm_summarization.measurement.quality import evaluate_run
from spark_llm_summarization.measurement.traces import (
    DocumentTrace,
    EventTrace,
    create_session,
)
from spark_llm_summarization.models import TokenizedDocument
from spark_llm_summarization.summarization.merge import build_merge_plan
from spark_llm_summarization.summarization.workflow import summarize_document
from tests.fixtures.backends import BatchBackend


def calibration_run(
    directory, config, sources, *, chunk_seconds=2.0, merge_seconds=5.0
):
    directory = Path(directory)
    session = create_session(directory, sample_interval_seconds=1.0)
    clock = [10**12]

    def now():
        clock[0] += 10**6

        return clock[0]

    class TimedBackend(BatchBackend):
        def events(self, stage, size, **kwargs):
            previous = self.on_event

            def observe(event, fields):
                if event == "gpu_execution_finished":
                    seconds = chunk_seconds if stage == "chunk" else merge_seconds
                    clock[0] += int(seconds * 10**9) - 10**6
                    fields["generation_seconds"] = seconds

                if previous:
                    previous(event, fields)

            self.on_event = observe

            try:
                super().events(stage, size, **kwargs)
            finally:
                self.on_event = previous

    metadata = dict(
        dataset={
            key: config["dataset"][key]
            for key in ("name", "config", "split", "revision")
        },
        tokenizer=dict(
            name=config["model"]["name"],
            revision=config["model"]["revision"],
            packages={
                key: config["runtime"]["packages"][key]
                for key in ("transformers", "tokenizers")
            },
        ),
    )
    rows = [
        dict(
            document_id=name,
            source="GAO",
            source_token_count=count,
            text_sha256=digest(name.encode()),
            reference_sha256=digest(b"s"),
        )
        for name, count in sources
    ]
    manifest = dict(
        format_version=1,
        profile="calibration",
        metadata=metadata,
        documents=rows,
        selection=dict(
            calibration_document_count=len(rows),
            evaluation_document_count=len(rows),
            source_quotas=dict(GAO=len(rows), CRS=0),
        ),
        statistics=workload_statistics(rows),
    )
    task = dict(
        host="fixture-worker",
        pid=100,
        stage_id=1,
        partition_id=0,
        task_attempt_id=1,
        attempt_number=0,
    )
    trace = EventTrace(session, scope="document", task=task)
    trace.host = task["host"]
    plans, executions = {}, []

    with (
        patch("time.monotonic_ns", side_effect=now),
        patch("time.time_ns", side_effect=lambda: clock[0]),
    ):
        started = now()
        for name, count in sources:
            size = config["chunking"]["max_source_tokens"]
            plan = build_merge_plan(name, (count + size - 1) // size, fan_in=2)
            plans[name] = plan
            execution = summarize_document(
                TokenizedDocument(name, (10,) * count),
                TimedBackend(),
                max_source_tokens=size,
                plan=plan,
                trace=DocumentTrace(trace, plan),
            )
            executions.append(execution)

        trace.emit("gpu_sample", utilization_percent=50, memory_used_bytes=300)
        finished = now()

    duration = (finished - started) / 1e9
    summaries = [asdict(execution.summary) for execution in executions]
    software = {
        "src/fixture_backend.py": b"# synthetic regression fixture\n",
        "uv.lock": b"fixture lock\n",
    }

    for name, content in software.items():
        target = directory / "source" / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content)

    artifacts = {
        "resolved-config.json": config,
        "input-manifest.json": manifest,
        "plans.json": {name: asdict(plan) for name, plan in plans.items()},
        "corpus.json": [
            dict(document_id=name, text=name, reference_summary="s")
            for name, _ in sources
        ],
        "summaries.json": summaries,
        "accepted.json": dict(
            success=True,
            mode="calibration",
            document_count=len(rows),
            source_tokens=sum(count for _, count in sources),
            manifest_sha256=fingerprint(manifest),
            summaries={
                row["document_id"]: digest(row["summary"].encode()) for row in summaries
            },
        ),
        "timing.json": dict(
            start_monotonic_ns=started,
            finish_monotonic_ns=finished,
            start_wall_time_ns=started,
            finish_wall_time_ns=finished,
            complete_job_seconds=duration,
            phases={},
        ),
        "assignments.json": dict(
            assignments=[
                dict(document_id=name, source_token_count=count)
                for name, count in sources
            ]
        ),
        "partition-results.json": [
            dict(
                partition_id=0,
                task=task,
                document_ids=[name for name, _ in sources],
                executions=[asdict(execution) for execution in executions],
                measurements=[1],
                started_monotonic_ns=started,
                finished_monotonic_ns=finished,
            )
        ],
        "worker-pool.json": dict(
            allocation=[
                dict(
                    environment=dict(
                        nvidia_smi="NVIDIA RTX 3070, GPU-fixture, fixture-driver, 8192",
                        errors=[],
                    )
                )
            ],
            replicas=[
                dict(
                    task=task,
                    model_identity=dict(host=task["host"]),
                    warmup_measurements=[],
                )
            ],
        ),
        "source-hashes.json": {
            name: digest(content) for name, content in software.items()
        },
        "analysis-complete.json": dict(success=True),
    }
    native = [
        dict(
            Event="SparkListenerTaskEnd",
            **{
                "Stage ID": 1,
                "Task Info": {
                    "Task ID": 1,
                    "Attempt": 0,
                    "Launch Time": started // 10**6,
                    "Finish Time": finished // 10**6 + 1,
                },
                "Task End Reason": {"Reason": "Success"},
                "Task Metrics": {},
            },
        ),
        dict(Event="SparkListenerApplicationEnd"),
    ]
    (directory / "raw/spark-events/events_1_fixture").write_text(
        "".join(json.dumps(row) + "\n" for row in native)
    )

    for name, value in artifacts.items():
        write_new(directory / name, value)

    analyze_run(directory)
    evaluate_run(directory)

    return directory
