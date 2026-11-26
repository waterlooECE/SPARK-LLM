"""Process-lifetime host RSS checkpoints, separate from GPU and JVM memory."""

from __future__ import annotations

from contextlib import contextmanager
import os
from pathlib import Path
import socket
import sys
import time

from spark_llm_summarization.artifacts import json_bytes


def process_memory_checkpoint(name: str, *, scope: str) -> dict:
    """Read this Python process's lifetime RSS high-water mark in bytes.

    Checkpoints do not measure current RSS, an isolated phase peak, or the memory
    of child processes. A reused Spark Python worker retains its earlier peak.
    """
    checkpoint = {
        "checkpoint": name,
        "scope": scope,
        "host": socket.gethostname().split(".")[0],
        "pid": os.getpid(),
        "monotonic_ns": time.monotonic_ns(),
        "wall_time_ns": time.time_ns(),
        "process_lifetime_max_rss_bytes": None,
    }

    try:
        import resource

        if sys.platform == "darwin":
            unit_bytes = 1
        elif sys.platform.startswith("linux"):
            unit_bytes = 1024
        else:
            raise RuntimeError("ru_maxrss units are not defined for this platform")

        maximum_rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss

        if maximum_rss < 0:
            raise ValueError("ru_maxrss must be nonnegative")

        checkpoint.update(
            status="available",
            process_lifetime_max_rss_bytes=int(maximum_rss * unit_bytes),
        )
    except (ImportError, OSError, RuntimeError, ValueError) as exc:
        checkpoint.update(status="unavailable", reason=str(exc))

    return checkpoint


class HostMemoryRecorder:
    """Persist driver checkpoints and copied worker events without pooling peaks."""

    def __init__(self, path: Path):
        self.path = Path(path)
        self.report = {
            "format_version": 1,
            "method": "resource.getrusage(resource.RUSAGE_SELF).ru_maxrss",
            "units": "bytes",
            "semantics": {
                "measurement": "Process-lifetime RSS high-water marks at named checkpoints.",
                "process_scope": "One Python process, including its native host allocations; excludes children, JVM processes and GPU device memory.",
                "phase_scope": "Checkpoints bound operations but are not isolated phase peaks. Do not subtract or sum high-water marks across phases or processes.",
                "serialization": "RDD construction and collect checkpoints cover driver serialization/deserialization boundaries without isolating their memory cost.",
                "worker_reuse": "Worker high-water marks may include model initialization and earlier tasks in the same Python process.",
                "timing": "Checkpoints marked inside_complete_job include their collection and persistence overhead in job time. The after-acceptance checkpoint and final artifact persistence follow the unchanged acceptance clock endpoint.",
            },
            "unavailable": {
                "instantaneous_rss": "No periodic or current-RSS samples are collected.",
                "driver_jvm": "Not measured.",
                "executor_jvm": "Not measured.",
                "combined_process_peak": "Not measured; process peaks have different times and must not be summed.",
            },
            "driver_checkpoints": [],
            "worker_records": {
                "status": "not_collected",
                "source": "raw/traces/*.jsonl, event=host_memory_checkpoint",
                "checkpoints": [],
            },
        }

    def checkpoint(
        self,
        name: str,
        *,
        inside_complete_job: bool = True,
        persist: bool = True,
        outcome: str | None = None,
    ) -> dict:
        """Append a driver checkpoint, retaining partial evidence on job failure."""
        checkpoint = process_memory_checkpoint(name, scope="driver_python")
        checkpoint["inside_complete_job"] = inside_complete_job

        if outcome is not None:
            checkpoint["outcome"] = outcome

        self.report["driver_checkpoints"].append(checkpoint)

        if persist:
            self.save()

        return checkpoint

    def record_workers(self, events: list[dict]) -> None:
        """Retain individual worker trace checkpoints, including task identity."""
        checkpoints = [
            event for event in events if event["event"] == "host_memory_checkpoint"
        ]
        self.report["worker_records"].update(
            status="collected" if checkpoints else "not_observed",
            checkpoints=checkpoints,
        )
        self.save()

    def save(self) -> None:
        """Atomically update this live run's snapshot without aggregating peaks."""
        temporary = self.path.with_name(f".{self.path.name}.{os.getpid()}.tmp")

        try:
            temporary.write_bytes(json_bytes(self.report))
            temporary.replace(self.path)
        finally:
            temporary.unlink(missing_ok=True)


@contextmanager
def driver_memory_boundary(recorder: HostMemoryRecorder | None, name: str):
    """Checkpoint an operation on success or failure; optional for legacy callers."""
    if recorder is None:
        yield
        return

    recorder.checkpoint(f"before_{name}")

    try:
        yield
    finally:
        recorder.checkpoint(
            f"after_{name}",
            outcome="failed" if sys.exception() is not None else "completed",
        )


@contextmanager
def worker_memory_boundary(trace, name: str):
    """Save task-local lifetime checkpoints to existing worker traces."""
    if trace is None:
        yield
        return

    trace.emit(
        "host_memory_checkpoint",
        memory=process_memory_checkpoint(f"before_{name}", scope="worker_python"),
    )

    try:
        yield
    finally:
        trace.emit(
            "host_memory_checkpoint",
            memory=process_memory_checkpoint(f"after_{name}", scope="worker_python"),
            outcome="failed" if sys.exception() is not None else "completed",
        )
