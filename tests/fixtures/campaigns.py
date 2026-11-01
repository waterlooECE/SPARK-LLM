"""Shared campaign setup and synthetic run artifacts for CPU tests."""

import io
import json
import tempfile
import time
from contextlib import redirect_stdout
from dataclasses import asdict
from pathlib import Path

from spark_llm_summarization.artifacts import digest, json_bytes, read_json, write_new
from spark_llm_summarization.config import load_config
from spark_llm_summarization.data.workloads import workload_statistics
from spark_llm_summarization.experiments.runner import (
    freeze_campaign,
    run_campaign,
)
from spark_llm_summarization.measurement.metrics import analyze_run
from spark_llm_summarization.measurement.quality import evaluate_run
from spark_llm_summarization.measurement.traces import (
    EventTrace,
    create_session,
    read_events,
)
from spark_llm_summarization.models import TokenizedDocument
from spark_llm_summarization.summarization.batching import summarize_partition
from spark_llm_summarization.summarization.merge import build_merge_plan
from tests.fixtures.backends import BatchBackend

ROOT = Path(__file__).resolve().parents[2]


class CampaignFixture:
    """Provide setup and a fake executor to unittest.TestCase subclasses."""

    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.config = load_config(ROOT / "configs/development-two-gpu.toml")
        self.base = self.root / "base.json"
        self.base.write_bytes(json_bytes(self.config))
        self.calibration = self.manifest("calibration", "calibration")
        self.evaluation = self.manifest("high", "evaluation")
        self.calls = []

    def manifest(self, profile, prefix):
        rows = [
            dict(
                document_id=f"{prefix}-{i}",
                source=source,
                source_token_count=count,
                text_sha256=digest(f"{prefix}-{i}".encode()),
                reference_sha256=digest(f"ref-{prefix}-{i}".encode()),
            )
            for i, (source, count) in enumerate((("GAO", 5), ("CRS", 7)))
        ]
        manifest = dict(
            format_version=1,
            profile=profile,
            documents=rows,
            metadata=dict(
                dataset={
                    k: self.config["dataset"][k]
                    for k in ("name", "config", "split", "revision")
                },
                tokenizer=dict(
                    name=self.config["model"]["name"],
                    revision=self.config["model"]["revision"],
                    packages={
                        k: self.config["runtime"]["packages"][k]
                        for k in ("transformers", "tokenizers")
                    },
                ),
            ),
            selection=dict(
                calibration_document_count=2,
                evaluation_document_count=2,
                source_quotas=dict(GAO=1, CRS=1),
            ),
            statistics=workload_statistics(rows),
        )
        path = self.root / f"{profile}.json"
        path.write_bytes(json_bytes(manifest))

        return path

    def freeze(
        self,
        *,
        purpose="calibration",
        repetitions=3,
        seed=17,
        conditions=None,
        name="campaign",
        rules=True,
        comparisons=(),
        stage_order=None,
    ):
        manifest = self.evaluation if purpose == "benchmark" else self.calibration

        if conditions is None:
            conditions = [
                dict(
                    id=f"{policy}-p{p}",
                    manifest=str(manifest),
                    gpu_workers=p,
                    partitions=3,
                    partition_policy=policy,
                )
                for p in (1, 2)
                for policy in ("equal_count", "token_balanced")
            ]

        lines = [
            "format_version = 1",
            f"base_config = {json.dumps(str(self.base))}",
            f"purpose = {json.dumps(purpose)}",
            f"repetitions = {repetitions}",
            f"run_order_seed = {seed}",
            f"calibration_manifest = {json.dumps(str(self.calibration))}",
        ]

        if stage_order is not None:
            lines.append("stage_order = " + json.dumps(stage_order))

        if rules:
            lines += [
                "[exclusion_rules]",
                'external_workload = "Documented unrelated resource activity during the run"',
            ]

        for row in conditions:
            lines += [
                "[[conditions]]",
                *(f"{key} = {json.dumps(value)}" for key, value in row.items()),
            ]

        for row in comparisons:
            lines += [
                "[[comparisons]]",
                *(f"{key} = {json.dumps(value)}" for key, value in row.items()),
            ]

        spec = self.root / f"{name}.toml"
        spec.write_text("\n".join(lines) + "\n")
        directory = self.root / name

        return directory, freeze_campaign(spec, directory)

    def successful_executor(self, command, *, cwd, env, log):
        self.calls.append(command)

        self.assertEqual(env["PYTHONPATH"], str(Path(cwd) / "src"))
        argument = lambda key: command[command.index(key) + 1]
        config = load_config(argument("--config"))
        manifest_bytes = Path(argument("--manifest")).read_bytes()
        manifest = json.loads(manifest_bytes)
        result = Path(argument("--output"))
        plan = read_json(Path(cwd).parent / "plan.json")
        p, policy = (
            config["execution"]["gpu_workers"],
            config["execution"]["partition_policy"],
        )
        duration = {
            ("equal_count", 1): 12,
            ("equal_count", 2): 8,
            ("token_balanced", 1): 10,
            ("token_balanced", 2): 5,
        }[policy, p]
        assignments = read_json(argument("--expected-assignments"))
        size = config["chunking"]["max_source_tokens"]
        plans = {
            row["document_id"]: build_merge_plan(
                row["document_id"],
                (row["source_token_count"] + size - 1) // size,
                fan_in=2,
            )
            for row in manifest["documents"]
        }
        session = create_session(result, sample_interval_seconds=1.0)
        started, wall = time.monotonic_ns(), time.time_ns()
        native, partitions, summaries = [], [], []

        for partition in range(config["execution"]["partitions"]):
            task = dict(
                host=f"worker-{partition % p}",
                pid=100 + partition % p,
                stage_id=3,
                partition_id=partition,
                task_attempt_id=partition,
                attempt_number=0,
            )
            trace = EventTrace(session, scope="document", task=task)
            trace.host = task["host"]
            beginning, launch = time.monotonic_ns(), time.time_ns() // 10**6
            identifiers = [
                a["document_id"]
                for a in assignments["assignments"]
                if a["partition_id"] == partition
            ]
            documents = []
            for identifier in identifiers:
                row = next(
                    r for r in manifest["documents"] if r["document_id"] == identifier
                )
                documents.append(
                    TokenizedDocument(identifier, (10,) * row["source_token_count"])
                )

            completed = summarize_partition(
                documents,
                BatchBackend(),
                plans=plans,
                width=config["batching"]["chunk_width"],
                admission=config["batching"]["max_inflight_documents"],
                max_source_tokens=size,
                trace=trace,
            )
            executions = [asdict(execution) for execution in completed]
            summaries.extend(asdict(execution.summary) for execution in completed)
            trace.emit("gpu_sample", utilization_percent=50, memory_used_bytes=300)
            finished, finish_ms = time.monotonic_ns(), time.time_ns() // 10**6 + 1
            calls = [
                e["statistics"]
                for e in read_events(session)
                if e["event"] == "call_completed" and e["task"] == task
            ]
            partitions.append(
                dict(
                    partition_id=partition,
                    task=task,
                    document_ids=identifiers,
                    executions=executions,
                    measurements=calls,
                    started_monotonic_ns=beginning,
                    finished_monotonic_ns=finished,
                )
            )
            native.append(
                dict(
                    Event="SparkListenerTaskEnd",
                    **{
                        "Stage ID": 3,
                        "Task Info": {
                            "Task ID": partition,
                            "Attempt": 0,
                            "Launch Time": launch,
                            "Finish Time": finish_ms,
                        },
                        "Task End Reason": {"Reason": "Success"},
                        "Task Metrics": {},
                    },
                )
            )

        native.append(dict(Event="SparkListenerApplicationEnd"))
        (result / "raw/spark-events/events_1_fixture").write_text(
            "".join(json.dumps(row) + "\n" for row in native)
        )
        values = {
            "resolved-config.json": config,
            "assignments.json": assignments,
            "input-manifest.json": manifest,
            "corpus.json": [
                dict(
                    document_id=row["document_id"],
                    text=row["document_id"],
                    reference_summary="ref-" + row["document_id"],
                )
                for row in manifest["documents"]
            ],
            "summaries.json": summaries,
            "accepted.json": dict(
                success=True,
                mode=argument("--run-purpose"),
                document_count=2,
                source_tokens=12,
                manifest_sha256=digest(manifest_bytes),
                summaries={
                    row["document_id"]: digest(row["summary"].encode())
                    for row in summaries
                },
            ),
            "timing.json": dict(
                start_monotonic_ns=started,
                finish_monotonic_ns=started + duration * 10**9,
                start_wall_time_ns=wall,
                finish_wall_time_ns=wall + duration * 10**9,
                complete_job_seconds=duration,
                phases={},
            ),
            "analysis-complete.json": dict(success=True),
            "source-hashes.json": {
                name.removeprefix("source/"): sha
                for name, sha in plan["files"].items()
                if name.startswith("source/src/")
            },
            "partition-results.json": partitions,
            "worker-pool.json": {
                "replicas": [
                    dict(
                        model_identity=dict(host=f"worker-{i}"), warmup_measurements=[]
                    )
                    for i in range(p)
                ]
            },
            "plans.json": {key: asdict(value) for key, value in plans.items()},
        }

        for name, value in values.items():
            write_new(result / name, value)

        analyze_run(result)
        evaluate_run(result)
        log.write("fixture process completed\n")

        return 0

    def execute(self, directory, **kwargs):
        with redirect_stdout(io.StringIO()):
            return run_campaign(directory, **kwargs)

    def staged_conditions(self):
        return [
            dict(
                id=f"{policy}-p{workers}",
                manifest=str(self.calibration),
                gpu_workers=workers,
                partitions=3,
                partition_policy=policy,
                stage="baseline" if workers == 1 else "scaling",
            )
            for workers in (1, 2)
            for policy in ("equal_count", "token_balanced")
        ]
