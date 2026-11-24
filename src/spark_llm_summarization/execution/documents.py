"""Native Spark document placement and verified process-owned GPU replicas."""

from collections import Counter
from functools import partial
import time

from spark_llm_summarization.execution.spark import (
    PartitionExecution,
    _partition_key,
    partition_memberships,
    share_task_files_with_driver,
    task_identity,
    validate_spark_configuration,
)
from spark_llm_summarization.measurement.host_memory import (
    driver_memory_boundary,
    worker_memory_boundary,
)


def _execute_partition(
    partition, rows, *, config, memberships, plans, replicas, trace_session=None
):
    from pyspark import TaskContext
    from spark_llm_summarization.summarization.inference import get_worker_summarizer

    share_task_files_with_driver()
    started = time.monotonic_ns()
    task = task_identity(TaskContext.get())
    trace = None

    if trace_session is not None:
        from spark_llm_summarization.measurement.traces import EventTrace

        trace = EventTrace(trace_session, scope="document", task=task)
        trace.emit("partition_started")

    with worker_memory_boundary(trace, "document_partition"):
        received = list(rows)
        expected = memberships[partition]
        ids = [document.document_id for _, document in received]

        if task["partition_id"] != partition or any(
            key != partition for key, _ in received
        ):
            raise RuntimeError(
                "Spark physical partition differs from the saved assignment"
            )

        if Counter(ids) != Counter(expected):
            raise RuntimeError(
                "Spark partition contains missing, duplicate or unexpected documents"
            )

        calls, executions = [], []
        identity = None
        summarizer = None

        try:
            if received:
                summarizer = get_worker_summarizer(config, on_measurement=calls.append)
                identity = summarizer.identity()
                allocated = replicas[task["host"]]

                if (
                    any(
                        identity[key] != allocated[key]
                        for key in ("pid", "model_instance_id", "gpu_uuid")
                    )
                    or identity["model_load_count"] != 1
                ):
                    raise RuntimeError(
                        f"Spark Python worker lost its initialized model: expected {allocated}, got {identity}"
                    )

                by_id = {document.document_id: document for _, document in received}
                from spark_llm_summarization.summarization.batching import (
                    summarize_partition,
                )
                from spark_llm_summarization.summarization.streaming import (
                    summarize_streaming_partition,
                )

                batching = config["batching"]
                if batching.get("document_schedule") == "streaming":
                    execute_reports = partial(
                        summarize_streaming_partition, merge_width=batching["merge_width"]
                    )
                else:
                    execute_reports = partial(
                        summarize_partition, admission=batching["max_inflight_documents"]
                    )

                executions.extend(
                    execute_reports(
                        [by_id[key] for key in expected],
                        summarizer,
                        plans=plans,
                        width=batching["chunk_width"],
                        max_source_tokens=config["chunking"]["max_source_tokens"],
                        trace=trace,
                    )
                )
                identity = summarizer.identity()

            if trace is not None:
                trace.emit("partition_finished")

            yield PartitionExecution(
                partition,
                task,
                expected,
                tuple(executions),
                identity,
                tuple(calls),
                started,
                time.monotonic_ns(),
            )
        except BaseException as exc:
            if trace is not None:
                trace.emit(
                    "partition_failed", error_type=type(exc).__name__, error=str(exc)
                )

            raise
        finally:
            if summarizer is not None:
                summarizer.on_measurement = None


def validate_partition_results(
    results, documents, assignments, plans, *, partition_count, pool
):
    memberships = partition_memberships(
        documents, assignments, partition_count=partition_count
    )

    if Counter(row.partition_id for row in results) != Counter(range(partition_count)):
        raise ValueError("Missing, duplicate or unexpected physical partition results")

    replicas = {row["task"]["host"]: row["model_identity"] for row in pool["replicas"]}
    seen = []

    for row in results:
        if row.task["host"] not in replicas:
            raise ValueError("A task ran outside the allocated GPU pool")

        address = row.task["gpu_addresses"][0]

        if (
            address.startswith("GPU-")
            and address != replicas[row.task["host"]]["gpu_uuid"]
        ):
            raise ValueError("Task GPU address differs from the initialized replica")

        if (
            row.document_ids != memberships[row.partition_id]
            or row.task["partition_id"] != row.partition_id
        ):
            raise ValueError(
                "Returned partition membership differs from its assignment"
            )

        if row.task["attempt_number"] != 0:
            raise ValueError(
                "Unexpected task retry in the controlled single-attempt execution"
            )

        if (
            tuple(execution.summary.document_id for execution in row.executions)
            != row.document_ids
        ):
            raise ValueError("Missing, duplicate or misidentified final summaries")

        if row.document_ids:
            replica = replicas.get(row.task["host"])

            if row.model_identity != replica or row.task["pid"] != replica["pid"]:
                raise ValueError("Model identity changed across Spark tasks/stages")

        expected_chunks = expected_merges = 0
        for execution in row.executions:
            identifier = execution.summary.document_id

            if (
                not execution.summary.summary.strip()
                or execution.plan != plans[identifier]
            ):
                raise ValueError("Empty final summary or changed merge topology")

            if tuple(s.chunk_id for s in execution.chunk_summaries) != tuple(
                range(plans[identifier].chunk_count)
            ):
                raise ValueError("Incomplete chunk coverage in the accepted result")

            expected_chunks += execution.plan.chunk_count
            expected_merges += len(execution.plan.nodes)
            seen.append(identifier)

        if len(row.measurements) != expected_chunks + expected_merges or Counter(
            m.stage for m in row.measurements
        ) != Counter(chunk=expected_chunks, merge=expected_merges):
            raise ValueError("Required chunk/merge calls were skipped or duplicated")

    if Counter(seen) != Counter(document.document_id for document in documents):
        raise ValueError("Final summaries do not cover every input exactly once")


def execute_documents(
    context,
    documents,
    assignments,
    plans,
    config,
    pool,
    *,
    trace_session=None,
    host_memory=None,
):
    validate_spark_configuration(context, config)
    count = config["execution"]["partitions"]
    memberships = partition_memberships(documents, assignments, partition_count=count)

    if set(plans) != {document.document_id for document in documents}:
        raise ValueError("Expected one predeclared graph per input document")

    by_id = {document.document_id: document for document in documents}
    pairs = [
        (assignment.partition_id, by_id[assignment.document_id])
        for assignment in assignments
    ]
    with driver_memory_boundary(host_memory, "document_rdd_construction"):
        rdd = context.parallelize(pairs, count).partitionBy(count, _partition_key)

    replicas = {row["task"]["host"]: row["model_identity"] for row in pool["replicas"]}
    result_rdd = rdd.mapPartitionsWithIndex(
        partial(
            _execute_partition,
            config=config,
            memberships=memberships,
            plans=plans,
            replicas=replicas,
            trace_session=trace_session,
        )
    )

    with driver_memory_boundary(host_memory, "document_collect"):
        results = result_rdd.collect()

    validate_partition_results(
        results, documents, assignments, plans, partition_count=count, pool=pool
    )

    return tuple(sorted(results, key=lambda row: row.partition_id))
