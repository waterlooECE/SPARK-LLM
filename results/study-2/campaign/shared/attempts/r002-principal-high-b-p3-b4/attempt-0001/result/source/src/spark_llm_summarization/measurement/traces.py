"""Flushed, process-local event traces on the verified shared run directory."""

from collections import Counter, defaultdict
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import threading
import time
import uuid


_write_lock = threading.Lock()
_samplers = {}


class SamplingLease:
    """Keep remote samplers alive only while the driver owns this run."""

    def __init__(self, session):
        self.control = Path(session["directory"]) / "sampling-control"
        self.stopped = threading.Event()
        self.thread = threading.Thread(
            target=self._refresh, name="sampling-lease", daemon=True
        )
        self.thread.start()

    def _refresh(self):
        while not self.stopped.wait(5):
            self.control.write_text(f"running {uuid.uuid4().hex}\n")

    def close(self):
        self.stopped.set()
        self.thread.join()


class EventTrace:
    """Append flushed process-local events to a shared run trace directory."""

    def __init__(self, session, *, scope, task=None):
        self.session = session
        self.scope = scope
        self.task = task
        self.host = socket.gethostname().split(".")[0]
        self.pid = os.getpid()
        self.path = (
            Path(session["directory"]) / "traces" / f"{self.host}-{self.pid}.jsonl"
        )

    def emit(self, event, **fields):
        row = dict(
            run_id=self.session["run_id"],
            host=self.host,
            pid=self.pid,
            scope=self.scope,
            task=self.task,
            event=event,
            monotonic_ns=time.monotonic_ns(),
            wall_time_ns=time.time_ns(),
            **fields,
        )

        with _write_lock, self.path.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(row, allow_nan=False) + "\n")
            stream.flush()

        return row["monotonic_ns"]


def create_session(output, *, sample_interval_seconds):
    """Create shared trace directories and an existing NFS-coherent control file.

    Reusing the control file avoids cached missing-entry results at shutdown.
    """
    directory = (Path(output) / "raw").resolve()
    (directory / "traces").mkdir(parents=True)
    (directory / "probes").mkdir()
    (directory / "spark-events").mkdir()

    (directory / "sampling-control").write_text("running\n")
    session = dict(
        run_id=uuid.uuid4().hex,
        directory=str(directory),
        sample_interval_seconds=sample_interval_seconds,
    )
    (directory / "session.json").write_text(json.dumps(session) + "\n")

    return session


def probe_shared_directory(session, task):
    directory = Path(session["directory"])

    if json.loads((directory / "session.json").read_text()) != session:
        raise RuntimeError("Worker cannot read this run's shared trace directory")

    name = f"{task['host']}-{task['pid']}.json"
    (directory / "probes" / name).write_text(
        json.dumps(dict(run_id=session["run_id"], task=task))
    )

    return name


def start_gpu_sampler(session):
    """Start one independently controlled sampler for this model worker.

    The sampler survives Spark retiring an idle Python worker and acknowledges
    the driver stop marker before the run can be accepted.
    """
    key = session["run_id"]

    if key in _samplers:
        return

    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join(sys.path)
    log = (
        Path(session["directory"])
        / "traces"
        / f"{socket.gethostname()}-{os.getpid()}-sampler.stderr.log"
    )

    with log.open("a") as stream:
        process = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "spark_llm_summarization.measurement.gpu_sampler",
                json.dumps(session),
                str(os.getpid()),
            ],
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=stream,
            start_new_session=True,
        )

    _samplers[key] = process
    deadline = time.monotonic() + 10
    while True:
        if any(
            e["event"] == "sampler_started"
            and e.get("owner_pid") == os.getpid()
            and e["host"] == socket.gethostname().split(".")[0]
            for e in read_events(session)
        ):
            return

        if process.poll() is not None or time.monotonic() >= deadline:
            if process.poll() is None:
                process.terminate()

            process.wait()
            raise RuntimeError(
                "GPU sampler failed to start; inspect this run's sampler traces"
            )

        time.sleep(0.05)


def read_events(session):
    events = []
    for path in sorted((Path(session["directory"]) / "traces").glob("*.jsonl")):
        for line in path.read_text().splitlines():
            row = json.loads(line)

            if row["run_id"] != session["run_id"]:
                raise ValueError("Foreign run in trace")

            events.append(row)

    return events


def stop_gpu_sampling(session, replicas=(), *, timeout_seconds=10):
    (Path(session["directory"]) / "sampling-control").write_text("stop\n")
    expected = {
        (row["model_identity"]["host"], row["model_identity"]["pid"])
        for row in replicas
    }
    expected.update(
        (e["host"], e.get("owner_pid", e["pid"]))
        for e in read_events(session)
        if e["event"] == "sampler_started"
    )
    deadline = time.monotonic() + timeout_seconds
    while True:
        events = read_events(session)
        stopped = {
            (e["host"], e.get("owner_pid", e["pid"]))
            for e in events
            if e["event"] == "sampler_stopped"
        }

        if expected <= stopped:
            return events

        if time.monotonic() >= deadline:
            raise RuntimeError(f"GPU sampler did not flush/stop: {expected - stopped}")

        time.sleep(0.1)


class DocumentTrace:
    """Serial adapter: readiness, admission, dispatch and device work stay distinct."""

    def __init__(self, trace, plan):
        self.trace, self.plan = trace, plan
        self.ready = None
        self.outputs = {}

    def begin(self):
        self.ready = self.trace.emit(
            "document_started", document_id=self.plan.document_id
        )

    def call(self, node_id, predecessors, summarizer, operation):
        identifier = f"{self.plan.document_id}/{node_id}"
        ready = max((self.outputs[key] for key in predecessors), default=self.ready)
        common = dict(
            document_id=self.plan.document_id,
            node_id=node_id,
            call_id=identifier,
            batch_id=identifier,
            predecessor_ids=[f"{self.plan.document_id}/{key}" for key in predecessors],
        )
        queued = self.trace.emit("call_queued", dependency_ready_ns=ready, **common)
        dispatched = self.trace.emit("call_dispatched", **common)
        observed = {}
        previous = getattr(summarizer, "on_event", None)

        def observe(event, fields):
            when = self.trace.emit(event, **common, **fields)
            observed[event] = when

            if event == "gpu_execution_finished":
                observed.update(fields)

            if event == "request_prepared":
                observed.update(fields)

            if event == "output_available":
                observed.update(fields)

        summarizer.on_event = observe

        try:
            result = operation()
            completed = self.trace.emit(
                "call_completed",
                **common,
                dependency_ready_ns=ready,
                queue_entry_ns=queued,
                dispatch_ns=dispatched,
                gpu_start_ns=observed.get("gpu_execution_started"),
                gpu_end_ns=observed.get("gpu_execution_finished"),
                output_available_ns=observed.get("output_available"),
                statistics={
                    key: value
                    for key, value in observed.items()
                    if key
                    not in {
                        "request_prepared",
                        "gpu_execution_started",
                        "gpu_execution_finished",
                        "output_available",
                    }
                },
            )
            self.outputs[node_id] = observed.get("output_available", completed)

            return result
        except BaseException as exc:
            self.trace.emit(
                "call_failed", **common, error_type=type(exc).__name__, error=str(exc)
            )
            raise
        finally:
            summarizer.on_event = previous

    def complete(self):
        self.trace.emit(
            "document_completed",
            document_id=self.plan.document_id,
            final_call_id=f"{self.plan.document_id}/{self.plan.final_node_id}",
        )


def validate_call_traces(
    events,
    plans,
    *,
    source_token_counts=None,
    chunk_source_tokens=2048,
    distributed=False,
):
    """Reject missing events, changed dependencies, retries or impossible local order."""
    rows = [row for row in events if row["scope"] == "document"]

    if any(row["event"] in {"call_failed", "partition_failed"} for row in rows):
        raise ValueError("Failed document work in trace")

    expected = {}

    for document_id, plan in plans.items():
        if not isinstance(plan, dict):
            from dataclasses import asdict

            plan = asdict(plan)

        nodes = [(f"chunk:{i}", ()) for i in range(plan["chunk_count"])]
        nodes += [(node["node_id"], node["predecessor_ids"]) for node in plan["nodes"]]
        for node, predecessors in nodes:
            expected[f"{document_id}/{node}"] = [
                f"{document_id}/{key}" for key in predecessors
            ]

    calls = defaultdict(list)

    for row in rows:
        if "call_id" in row:
            calls[row["call_id"]].append(row)

    if set(calls) != set(expected):
        raise ValueError("Missing or unexpected logical calls in trace")

    completed = {}
    starts = [r for r in rows if r["event"] == "document_started"]

    if Counter(r["document_id"] for r in starts) != Counter({key: 1 for key in plans}):
        raise ValueError("Missing or duplicate document start events")

    starts = {r["document_id"]: r for r in starts}
    required = {
        "call_queued",
        "call_dispatched",
        "request_prepared",
        "gpu_execution_started",
        "gpu_execution_finished",
        "output_available",
        "call_completed",
    }

    for identifier, records in calls.items():
        if Counter(r["event"] for r in records) != Counter(
            {kind: 1 for kind in required}
        ):
            raise ValueError(f"Incomplete or duplicate call events: {identifier}")

        if any(
            r["predecessor_ids"] != expected[identifier]
            or r["task"]["attempt_number"] != 0
            for r in records
        ):
            raise ValueError("Changed dependencies or unexpected retry")

        if (
            len({(r["host"], r["pid"], r["task"]["task_attempt_id"]) for r in records})
            != 1
        ):
            raise ValueError("Logical call changed process/task")

        result = next(r for r in records if r["event"] == "call_completed")
        times = [
            result[key]
            for key in (
                "dependency_ready_ns",
                "queue_entry_ns",
                "dispatch_ns",
                "gpu_start_ns",
                "gpu_end_ns",
                "output_available_ns",
                "monotonic_ns",
            )
        ]

        if any(type(t) is not int for t in times) or times != sorted(times):
            raise ValueError("Invalid call timestamp order")

        by_kind = {row["event"]: row for row in records}
        for field, event in (
            ("queue_entry_ns", "call_queued"),
            ("dispatch_ns", "call_dispatched"),
            ("gpu_start_ns", "gpu_execution_started"),
            ("gpu_end_ns", "gpu_execution_finished"),
            ("output_available_ns", "output_available"),
        ):
            if result[field] != by_kind[event]["monotonic_ns"]:
                raise ValueError("Call timestamps do not match raw events")

        stats = result["statistics"]
        for key in (
            "input_tokens",
            "payload_input_tokens",
            "prompt_tokens",
            "generated_tokens",
            "payload_tokens",
        ):
            if type(stats.get(key)) is not int or stats[key] <= 0:
                raise ValueError("Invalid call token counts")

        if (
            stats["input_tokens"]
            != stats["payload_input_tokens"] + stats["prompt_tokens"]
        ):
            raise ValueError("Prompt/model input accounting differs")

        plan = plans[result["document_id"]]
        cap = (
            plan["max_summary_tokens"]
            if isinstance(plan, dict)
            else plan.max_summary_tokens
        )

        if not stats["payload_tokens"] <= stats["generated_tokens"] <= cap:
            raise ValueError("Generated tokens exceed the declared budget")

        if stats["hit_token_cap"] != (
            not stats["eos_reached"] and stats["generated_tokens"] == cap
        ):
            raise ValueError("EOS/cap accounting differs")

        if (
            type(stats["batch_width"]) is not int
            or stats["batch_width"] < 1
            or stats["padding_tokens"] < 0
            or stats["eos_inactive_slots"] < 0
        ):
            raise ValueError("Invalid batch statistics")

        if expected[identifier] and stats["batch_width"] != 1:
            raise ValueError("Merge batch width must remain one")

        if stats["stage"] != ("chunk" if not expected[identifier] else "merge"):
            raise ValueError("Call stage differs from graph")

        for event in ("request_prepared", "gpu_execution_finished", "output_available"):
            for key, value in by_kind[event].items():
                if key in stats and stats[key] != value:
                    raise ValueError("Call statistics differ from raw events")

        completed[identifier] = result

    receipts = [r for r in rows if r["event"] == "predecessor_received"]
    leaves = {key for key, deps in expected.items() if not deps}

    if distributed and Counter(r["predecessor_call_id"] for r in receipts) != Counter(
        {key: 1 for key in leaves}
    ):
        raise ValueError("Missing or duplicate transported chunk receipts")

    receipt_by_id = {r["predecessor_call_id"]: r for r in receipts}
    fragments = [r for r in rows if r["event"] == "source_chunks_ready"]

    def availability(key):
        return (
            receipt_by_id[key]["monotonic_ns"]
            if distributed and key in leaves
            else completed[key]["output_available_ns"]
        )

    for receipt in receipts:
        start = starts[receipt["document_id"]]

        if (
            any(receipt[key] != start[key] for key in ("host", "pid", "task"))
            or receipt["monotonic_ns"] < start["monotonic_ns"]
        ):
            raise ValueError("Invalid consumer receipt clock/task")

    for identifier, result in completed.items():
        predecessors = expected[identifier]

        if predecessors and result["dependency_ready_ns"] != max(
            availability(p) for p in predecessors
        ):
            raise ValueError("Merge readiness differs from predecessor availability")

        if predecessors:
            if any(
                completed[p]["host"] != result["host"]
                for p in predecessors
                if not (distributed and p in leaves)
            ):
                raise ValueError("Document-owned merge crossed host clocks")

            expected_tokens = sum(
                completed[p]["statistics"]["payload_tokens"] for p in predecessors
            )
            expected_tokens += (len(predecessors) - 1) * result["statistics"][
                "separator_tokens"
            ]

            if result["statistics"]["payload_input_tokens"] != expected_tokens:
                raise ValueError("Merge input does not cover every child payload")
        elif source_token_counts is not None:
            index = int(result["node_id"].split(":")[1])
            expected_tokens = min(
                chunk_source_tokens,
                source_token_counts[result["document_id"]]
                - index * chunk_source_tokens,
            )

            if result["statistics"]["payload_input_tokens"] != expected_tokens:
                raise ValueError("Chunk input differs from source coverage")

        start = starts[result["document_id"]]

        if distributed and not predecessors:
            matches = [
                r
                for r in fragments
                if r["document_id"] == result["document_id"]
                and r["task"] == result["task"]
                and r["host"] == result["host"]
            ]

            if len(matches) != 1:
                raise ValueError("Missing/duplicate source fragment readiness")

            start = matches[0]

        if any(result[key] != start[key] for key in ("host", "pid", "task")):
            raise ValueError("Document-owned work changed process/task")

        if not predecessors and result["dependency_ready_ns"] != start["monotonic_ns"]:
            raise ValueError(
                "Chunk readiness differs from prepared source availability"
            )

    batches = defaultdict(list)

    for call in completed.values():
        batches[call["batch_id"]].append(call)

    for batch in batches.values():
        maximum_input = max(c["statistics"]["input_tokens"] for c in batch)
        maximum_output = max(c["statistics"]["generated_tokens"] for c in batch)
        for call in batch:
            stats = call["statistics"]

            if (
                stats["batch_width"] != len(batch)
                or stats["padding_tokens"] != maximum_input - stats["input_tokens"]
                or stats["eos_inactive_slots"]
                != maximum_output - stats["generated_tokens"]
            ):
                raise ValueError("Batch membership/padding/EOS accounting differs")

            if any(call[key] != batch[0][key] for key in ("host", "pid", "task")):
                raise ValueError("Tensor batch crossed worker/task")

    documents = [r for r in rows if r["event"] == "document_completed"]

    if Counter(r["document_id"] for r in documents) != Counter(
        {key: 1 for key in plans}
    ):
        raise ValueError("Missing or duplicate document completion events")

    for row in documents:
        plan = plans[row["document_id"]]
        final = plan["final_node_id"] if isinstance(plan, dict) else plan.final_node_id

        if row["final_call_id"] != f"{row['document_id']}/{final}" or row[
            "monotonic_ns"
        ] < (
            availability(row["final_call_id"])
            if distributed and row["final_call_id"] in leaves
            else completed[row["final_call_id"]]["monotonic_ns"]
        ):
            raise ValueError("Document completed before its final call")

    return completed
