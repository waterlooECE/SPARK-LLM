"""Independent source chunks followed by ordered document regrouping and merging."""

from collections import Counter, defaultdict
from functools import partial
import time

from spark_llm_summarization.execution.spark import (
    PartitionExecution,
    partition_memberships,
    share_task_files_with_driver,
    task_identity,
    validate_spark_configuration,
)
from spark_llm_summarization.measurement.host_memory import (
    driver_memory_boundary,
    worker_memory_boundary,
)
from spark_llm_summarization.measurement.traces import DocumentTrace, EventTrace
from spark_llm_summarization.summarization.batching import traced_chunks
from spark_llm_summarization.summarization.chunking import chunk_document
from spark_llm_summarization.summarization.merge import merge_chunk_summaries
from spark_llm_summarization.summarization.workflow import DocumentExecution


def chunk_layout(documents, config):
    rows = []
    for document in documents:
        chunks = chunk_document(
            document, max_source_tokens=config["chunking"]["max_source_tokens"]
        )
        for chunk in chunks:
            partition = len(rows) % config["execution"]["partitions"]
            rows.append((partition, chunk))

    return tuple(rows)


def restore_summaries(identifier, rows, count):
    rows = tuple(rows)

    if any(summary.document_id != identifier for summary in rows):
        raise ValueError("Mixed document IDs before merging")

    if Counter(summary.chunk_id for summary in rows) != Counter(range(count)):
        raise ValueError("Missing or duplicate chunk summaries before merging")

    return tuple(sorted(rows, key=lambda summary: summary.chunk_id))


def _replica(config, replicas, task, calls):
    from spark_llm_summarization.summarization.inference import get_worker_summarizer

    model = get_worker_summarizer(config, on_measurement=calls.append)

    if (
        model.identity() != replicas[task["host"]]
        or task["pid"] != model.identity()["pid"]
    ):
        raise RuntimeError("Independent stage lost its initialized model process")

    return model


def _chunks(
    partition, rows, *, config, replicas, expected, plans, document_order, session
):
    from pyspark import TaskContext

    share_task_files_with_driver()
    started = time.monotonic_ns()
    task = task_identity(TaskContext.get())
    trace = EventTrace(session, scope="document", task=task) if session else None

    with worker_memory_boundary(trace, "independent_chunk_partition"):
        rows = list(rows)
        chunks = [chunk for _, chunk in rows]
        actual = [(chunk.document_id, chunk.chunk_id) for chunk in chunks]

        if (
            task["partition_id"] != partition
            or any(key != partition for key, _ in rows)
            or Counter(actual) != Counter(expected[partition])
        ):
            raise ValueError("Physical chunk partition differs from frozen source layout")

        calls, outputs = [], []
        model = None

        try:
            if chunks:
                model = _replica(config, replicas, task, calls)
                groups = defaultdict(list)
                for chunk in chunks:
                    groups[chunk.document_id].append(chunk)

                identifiers = sorted(
                    groups, key=lambda identifier: document_order[identifier]
                )
                admission = config["batching"]["max_inflight_documents"]
                width = config["batching"]["chunk_width"]
                for start in range(0, len(identifiers), admission):
                    window = identifiers[start : start + admission]
                    tracers, ready = {}, []
                    for identifier in window:
                        if trace:
                            tracer = DocumentTrace(trace, plans[identifier])
                            tracer.ready = trace.emit(
                                "source_chunks_ready", document_id=identifier
                            )
                            tracers[identifier] = tracer

                        ready.extend(
                            sorted(groups[identifier], key=lambda chunk: chunk.chunk_id)
                        )

                    for offset in range(0, len(ready), width):
                        batch = ready[offset : offset + width]

                        if trace:
                            values = traced_chunks(
                                batch, [tracers[c.document_id] for c in batch], model
                            )
                        else:
                            values = model.summarize_chunks(batch)

                        if [(s.document_id, s.chunk_id) for s in values] != _chunk_ids(
                            batch
                        ):
                            raise ValueError("Chunk batch changed membership")

                        outputs.extend(values)

            identifiers = sorted(
                {c.document_id for c in chunks}, key=lambda key: document_order[key]
            )
            yield PartitionExecution(
                partition_id=partition,
                task=task,
                document_ids=tuple(identifiers),
                executions=(),
                model_identity=model.identity() if model else None,
                measurements=tuple(calls),
                started_monotonic_ns=started,
                finished_monotonic_ns=time.monotonic_ns(),
                phase="chunks",
                chunk_summaries=tuple(outputs),
            )
        except BaseException as exc:
            if trace:
                trace.emit("partition_failed", error=str(exc))

            raise
        finally:
            if model:
                model.on_measurement = None


def _chunk_ids(chunks):
    return [(chunk.document_id, chunk.chunk_id) for chunk in chunks]


def _merges(partition, rows, *, config, replicas, memberships, plans, session):
    from pyspark import TaskContext

    share_task_files_with_driver()
    started = time.monotonic_ns()
    task = task_identity(TaskContext.get())
    trace = EventTrace(session, scope="document", task=task) if session else None

    with worker_memory_boundary(trace, "independent_merge_partition"):
        groups = defaultdict(list)

        for key, summary in rows:
            if key != partition:
                raise ValueError("Merge destination differs from saved assignment")

            groups[summary.document_id].append(summary)

        expected = memberships[partition]

        if task["partition_id"] != partition or set(groups) != set(expected):
            raise ValueError("Regrouped document membership differs from saved assignment")

        ordered = {
            key: restore_summaries(key, groups[key], plans[key].chunk_count)
            for key in expected
        }
        calls, executions = [], []
        model = None

        try:
            if expected:
                model = _replica(config, replicas, task, calls)
                for identifier in expected:
                    tracer = DocumentTrace(trace, plans[identifier]) if trace else None

                    if tracer:
                        tracer.begin()
                        for summary in ordered[identifier]:
                            node = f"chunk:{summary.chunk_id}"
                            tracer.outputs[node] = trace.emit(
                                "predecessor_received",
                                document_id=identifier,
                                predecessor_call_id=f"{identifier}/{node}",
                            )

                    final = merge_chunk_summaries(
                        ordered[identifier],
                        summarizer=model,
                        plan=plans[identifier],
                        trace=tracer,
                    )

                    if tracer:
                        tracer.complete()

                    executions.append(
                        DocumentExecution(final, plans[identifier], ordered[identifier])
                    )

            yield PartitionExecution(
                partition_id=partition,
                task=task,
                document_ids=expected,
                executions=tuple(executions),
                model_identity=model.identity() if model else None,
                measurements=tuple(calls),
                started_monotonic_ns=started,
                finished_monotonic_ns=time.monotonic_ns(),
                phase="merges",
            )
        except BaseException as exc:
            if trace:
                trace.emit("partition_failed", error=str(exc))

            raise
        finally:
            if model:
                model.on_measurement = None


def validate_independent_results(
    chunk_results, merge_results, documents, assignments, plans, config, pool
):
    count = config["execution"]["partitions"]
    layout = chunk_layout(documents, config)
    expected = {
        p: Counter(_chunk_ids(c for key, c in layout if key == p)) for p in range(count)
    }
    memberships = partition_memberships(documents, assignments, partition_count=count)
    replicas = {row["task"]["host"]: row["model_identity"] for row in pool["replicas"]}

    for rows, phase in ((chunk_results, "chunks"), (merge_results, "merges")):
        if Counter(row.partition_id for row in rows) != Counter(range(count)):
            raise ValueError("Missing or duplicate independent stage partition")

        for row in rows:
            task = row.task

            if (
                row.phase != phase
                or task["host"] not in replicas
                or task["partition_id"] != row.partition_id
                or task["attempt_number"] != 0
            ):
                raise ValueError("Changed stage membership or unexpected retry")

            if row.document_ids:
                if (
                    row.model_identity != replicas[task["host"]]
                    or task["pid"] != row.model_identity["pid"]
                ):
                    raise ValueError("Independent stage changed GPU model/process")

            if phase == "chunks":
                source_ids = {key[0] for key in expected[row.partition_id]}
                expected_ids = tuple(
                    d.document_id for d in documents if d.document_id in source_ids
                )

                if row.document_ids != expected_ids or row.executions:
                    raise ValueError("Chunk fragment document headers changed")

                if (
                    Counter(_chunk_ids(row.chunk_summaries))
                    != expected[row.partition_id]
                ):
                    raise ValueError("Chunk result does not cover source layout")

                required, stage = len(row.chunk_summaries), "chunk"
            else:
                final_ids = tuple(
                    execution.summary.document_id for execution in row.executions
                )

                if (
                    row.document_ids != memberships[row.partition_id]
                    or final_ids != row.document_ids
                    or row.chunk_summaries
                ):
                    raise ValueError("Missing/duplicate final documents")

                for execution in row.executions:
                    identifier = execution.summary.document_id

                    if (
                        execution.plan != plans[identifier]
                        or not execution.summary.summary.strip()
                    ):
                        raise ValueError("Changed graph or empty final summary")

                    restore_summaries(
                        identifier,
                        execution.chunk_summaries,
                        plans[identifier].chunk_count,
                    )

                required = sum(
                    len(execution.plan.nodes) for execution in row.executions
                )
                stage = "merge"

            if len(row.measurements) != required or any(
                m.stage != stage for m in row.measurements
            ):
                raise ValueError("Required logical calls were skipped or duplicated")


def execute_independent(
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
    """Execute source chunks independently, then regroup and merge in source order.

    The global chunk barrier and regroup shuffle remain inside complete-job time.
    """
    from pyspark import StorageLevel

    validate_spark_configuration(context, config)
    count = config["execution"]["partitions"]
    layout = chunk_layout(documents, config)
    expected = {
        p: tuple(_chunk_ids(c for key, c in layout if key == p)) for p in range(count)
    }
    replicas = {row["task"]["host"]: row["model_identity"] for row in pool["replicas"]}
    document_order = {document.document_id: i for i, document in enumerate(documents)}

    with driver_memory_boundary(host_memory, "independent_rdd_construction"):
        cached = (
            context.parallelize(layout, count)
            .partitionBy(count, lambda key: key)
            .mapPartitionsWithIndex(
                partial(
                    _chunks,
                    config=config,
                    replicas=replicas,
                    expected=expected,
                    plans=plans,
                    document_order=document_order,
                    session=trace_session,
                )
            )
            .persist(StorageLevel.MEMORY_AND_DISK)
        )

    try:
        with driver_memory_boundary(host_memory, "independent_chunk_collect"):
            chunks = tuple(cached.collect())

        placement = {
            assignment.document_id: assignment.partition_id
            for assignment in assignments
        }
        regrouped = cached.flatMap(
            lambda row: ((placement[s.document_id], s) for s in row.chunk_summaries)
        ).partitionBy(count, lambda key: key)
        merge_rdd = regrouped.mapPartitionsWithIndex(
            partial(
                _merges,
                config=config,
                replicas=replicas,
                memberships=partition_memberships(
                    documents, assignments, partition_count=count
                ),
                plans=plans,
                session=trace_session,
            )
        )

        with driver_memory_boundary(host_memory, "independent_merge_collect"):
            merges = tuple(merge_rdd.collect())

        validate_independent_results(
            chunks, merges, documents, assignments, plans, config, pool
        )

        return (
            tuple(sorted(chunks, key=lambda row: row.partition_id)),
            tuple(sorted(merges, key=lambda row: row.partition_id)),
        )
    finally:
        cached.unpersist()
