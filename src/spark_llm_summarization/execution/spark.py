"""Shared Spark resource checks, task records and persistent GPU worker allocation."""

from dataclasses import dataclass
from functools import partial
import os
import socket

from spark_llm_summarization.models import Chunk, ChunkSummary, InferenceMeasurement
from spark_llm_summarization.partitioning import validate_assignments
from spark_llm_summarization.summarization.workflow import DocumentExecution
from spark_llm_summarization.summarization.loading import validate_model_identity


@dataclass(frozen=True)
class PartitionExecution:
    partition_id: int
    task: dict
    document_ids: tuple[str, ...]
    executions: tuple[DocumentExecution, ...]
    model_identity: dict | None
    measurements: tuple[InferenceMeasurement, ...]
    started_monotonic_ns: int
    finished_monotonic_ns: int
    phase: str = "document"
    chunk_summaries: tuple[ChunkSummary, ...] = ()


def task_identity(context):
    resource = context.resources().get("gpu")
    addresses = tuple(resource.addresses) if resource else ()

    if len(addresses) != 1:
        raise RuntimeError("Each Spark task must receive exactly one GPU")

    return {
        "host": socket.gethostname().split(".")[0],
        "pid": os.getpid(),
        "stage_id": context.stageId(),
        "partition_id": context.partitionId(),
        "task_attempt_id": context.taskAttemptId(),
        "attempt_number": context.attemptNumber(),
        "gpu_addresses": addresses,
    }


def share_task_files_with_driver():
    """Let a driver running under another account read this task's run files.

    Executors inherit the Spark worker daemon's umask, which can make probes,
    traces and sampler logs private to the executor account. Only group and
    other read access is added; write access is unchanged.
    """
    current = os.umask(0)
    os.umask(current & ~0o044)


def validate_spark_configuration(context, config):
    expected = {
        "spark.master": config["spark"]["master"],
        "spark.cores.max": str(config["execution"]["gpu_workers"]),
        "spark.executor.cores": "1",
        "spark.task.cpus": "1",
        "spark.executor.resource.gpu.amount": "1",
        "spark.task.resource.gpu.amount": "1",
        "spark.python.worker.reuse": "true",
        "spark.speculation": "false",
        "spark.task.maxFailures": "1",
        "spark.stage.maxConsecutiveAttempts": "1",
        "spark.dynamicAllocation.enabled": "false",
        "spark.pyspark.python": config["spark"]["worker_python"],
    }
    actual = context.getConf()

    if context.version != config["runtime"]["packages"]["pyspark"]:
        raise RuntimeError("Spark runtime differs from the pinned configuration")

    for name, value in expected.items():
        if actual.get(name, None) != value:
            raise RuntimeError(
                f"Spark setting differs: {name}; expected {value}, got {actual.get(name, None)}"
            )

    if (
        config["batching"]["merge_width"] != 1
        or config["batching"]["formation_wait_ms"] != 0
    ):
        raise ValueError(
            "Merges require width one; adaptive formation waits are not implemented"
        )


def _allocation_probe(rows, *, config, trace_session=None):
    from pyspark import BarrierTaskContext
    from spark_llm_summarization.execution.environment import check_environment

    list(rows)
    share_task_files_with_driver()
    context = BarrierTaskContext.get()
    task = task_identity(context)
    probe = None

    if trace_session is not None:
        from spark_llm_summarization.measurement.traces import probe_shared_directory

        probe = probe_shared_directory(trace_session, task)

    environment = check_environment(config, gpu=True)

    if environment["errors"]:
        raise RuntimeError("; ".join(environment["errors"]))

    addresses = task["gpu_addresses"]

    if addresses[0].startswith("GPU-") and addresses[0] != environment["gpu_uuid"]:
        raise RuntimeError("Spark GPU assignment and physical GPU identity differ")

    context.barrier()
    yield {"task": task, "environment": environment, "trace_probe": probe}


def _initialize_replica(rows, *, config, trace_session=None):
    from pyspark import TaskContext
    from spark_llm_summarization.summarization.inference import get_worker_summarizer

    list(rows)
    share_task_files_with_driver()
    task = task_identity(TaskContext.get())
    calls = []
    summarizer = get_worker_summarizer(config, on_measurement=calls.append)
    trace = None

    if trace_session is not None:
        from spark_llm_summarization.measurement.traces import (
            EventTrace,
            start_gpu_sampler,
        )

        trace = EventTrace(trace_session, scope="startup", task=task)
        start_gpu_sampler(trace_session)
        summarizer.on_event = lambda event, fields: trace.emit(event, **fields)
        trace.emit("replica_initialization_started")

    try:
        before = summarizer.model_load_count
        summarizer.initialize()

        if before == 0 and config["startup"]["mode"] == "warm":
            tokens = summarizer.formatter.encode(
                "A routine inspection found no outstanding issues."
            )
            for index in range(config["startup"]["warmup_calls"]):
                if trace is not None:
                    trace.emit("warmup_started", warmup_index=index)

                summarizer.summarize_chunk(Chunk("__warmup__", index, tokens))

                if trace is not None:
                    trace.emit("warmup_finished", warmup_index=index)

        if trace is not None:
            trace.emit(
                "replica_initialization_finished", model_identity=summarizer.identity()
            )
    except BaseException as exc:
        if trace is not None:
            trace.emit(
                "initialization_failed", error_type=type(exc).__name__, error=str(exc)
            )

        raise
    finally:
        summarizer.on_measurement = None
        summarizer.on_event = None

    yield {
        "task": task,
        "model_identity": summarizer.identity(),
        "warmup_measurements": tuple(calls),
    }


def initialize_worker_pool(context, config, *, trace_session=None):
    """Allocate distinct GPUs and initialize persistent replicas in ordinary tasks.

    Ordinary Python tasks match later shuffle and inference worker reuse; Spark
    chooses the physical destinations.
    """
    validate_spark_configuration(context, config)
    count = config["execution"]["gpu_workers"]
    allocation = (
        context.parallelize(range(count), count)
        .barrier()
        .mapPartitions(
            partial(_allocation_probe, config=config, trace_session=trace_session)
        )
        .collect()
    )

    if trace_session is not None:
        import json
        from pathlib import Path

        for row in allocation:
            probe = json.loads(
                (
                    Path(trace_session["directory"]) / "probes" / row["trace_probe"]
                ).read_text()
            )

            if probe["run_id"] != trace_session["run_id"]:
                raise RuntimeError(
                    "Driver cannot verify the worker's shared-directory probe"
                )

    hosts = [row["task"]["host"] for row in allocation]
    uuids = [row["environment"]["gpu_uuid"] for row in allocation]

    if (
        len(set(hosts)) != count
        or len(set(uuids)) != count
        or not set(hosts) <= set(config["spark"]["expected_hosts"])
    ):
        raise RuntimeError(
            "The requested number of distinct configured GPU workers was not allocated"
        )

    replicas = (
        context.parallelize(range(count), count)
        .mapPartitions(
            partial(_initialize_replica, config=config, trace_session=trace_session)
        )
        .collect()
    )
    actual = [row["task"]["host"] for row in replicas]

    if len(actual) != count or set(actual) != set(hosts):
        raise RuntimeError(
            "Native Spark initialization did not reach each allocated GPU"
        )

    for row in replicas:
        identity = row["model_identity"]
        expected_uuid = uuids[hosts.index(row["task"]["host"])]

        if identity["model_load_count"] != 1 or identity["gpu_uuid"] != expected_uuid:
            raise RuntimeError(
                "Replica load count or destination differs from allocation"
            )

        validate_model_identity(identity, config)

    return {"allocation": allocation, "replicas": replicas}


def partition_memberships(documents, assignments, *, partition_count):
    """Return partition members in original manifest order for FIFO execution."""
    validate_assignments(documents, assignments, partition_count=partition_count)
    placement = {row.document_id: row.partition_id for row in assignments}

    return {
        partition: tuple(
            d.document_id for d in documents if placement[d.document_id] == partition
        )
        for partition in range(partition_count)
    }


def _partition_key(key):
    return key
