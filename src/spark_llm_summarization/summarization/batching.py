"""Bounded document windows and FIFO chunk batching shared by both Spark policies."""

import uuid

from spark_llm_summarization.summarization.chunking import chunk_document
from spark_llm_summarization.measurement.traces import DocumentTrace
from spark_llm_summarization.summarization.merge import (
    merge_chunk_summaries,
    validate_merge_plan,
)
from spark_llm_summarization.summarization.workflow import DocumentExecution


def traced_chunks(chunks, traces, summarizer):
    """Trace one physical batch as ordered logical calls and restore its callback."""
    batch_id = uuid.uuid4().hex
    records = []

    for chunk, trace in zip(chunks, traces):
        common = dict(
            document_id=chunk.document_id,
            node_id=f"chunk:{chunk.chunk_id}",
            call_id=f"{chunk.document_id}/chunk:{chunk.chunk_id}",
            batch_id=batch_id,
            predecessor_ids=[],
        )
        queued = trace.trace.emit(
            "call_queued", dependency_ready_ns=trace.ready, **common
        )
        dispatched = trace.trace.emit("call_dispatched", **common)
        records.append(
            dict(
                trace=trace,
                common=common,
                queued=queued,
                dispatched=dispatched,
                observed={},
            )
        )

    previous = summarizer.on_event

    def observe(event, fields):
        fields = dict(fields)

        if "row_index" not in fields:
            records[0]["trace"].trace.emit(event, **fields)

            return

        index = fields.pop("row_index")
        row = records[index]
        row["observed"][event] = row["trace"].trace.emit(
            event, **row["common"], **fields
        )
        row["observed"].update(fields)

    summarizer.on_event = observe

    try:
        outputs = summarizer.summarize_chunks(chunks)

        if [(s.document_id, s.chunk_id) for s in outputs] != [
            (c.document_id, c.chunk_id) for c in chunks
        ]:
            raise ValueError("Batch output membership/order changed")

        for row in records:
            observed, trace = row["observed"], row["trace"]
            trace.trace.emit(
                "call_completed",
                **row["common"],
                dependency_ready_ns=trace.ready,
                queue_entry_ns=row["queued"],
                dispatch_ns=row["dispatched"],
                gpu_start_ns=observed["gpu_execution_started"],
                gpu_end_ns=observed["gpu_execution_finished"],
                output_available_ns=observed["output_available"],
                statistics={
                    k: v
                    for k, v in observed.items()
                    if k
                    not in {
                        "request_prepared",
                        "gpu_execution_started",
                        "gpu_execution_finished",
                        "output_available",
                    }
                },
            )
            trace.outputs[row["common"]["node_id"]] = observed["output_available"]

        return outputs
    except BaseException as exc:
        for row in records:
            row["trace"].trace.emit(
                "call_failed",
                **row["common"],
                error_type=type(exc).__name__,
                error=str(exc),
            )

        raise
    finally:
        summarizer.on_event = previous


def summarize_partition(
    documents,
    summarizer,
    *,
    plans,
    width,
    admission,
    max_source_tokens=2048,
    trace=None,
):
    """Summarize bounded FIFO document windows, then merge each report at width one."""
    if (
        type(width) is not int
        or width < 1
        or type(admission) is not int
        or admission < 1
    ):
        raise ValueError("Positive batch/admission bounds required")

    results = []

    for start in range(0, len(documents), admission):
        window = documents[start : start + admission]
        chunks, tracers, summaries = [], {}, {d.document_id: [] for d in window}

        for document in window:
            plan = plans[document.document_id]
            leaves = chunk_document(document, max_source_tokens=max_source_tokens)
            validate_merge_plan(plan, summarizer)

            if plan.document_id != document.document_id or plan.chunk_count != len(
                leaves
            ):
                raise ValueError("Document source differs from frozen graph")

            if trace:
                tracers[document.document_id] = DocumentTrace(trace, plan)
                tracers[document.document_id].begin()

            chunks.extend(leaves)

        for offset in range(0, len(chunks), width):
            batch = chunks[offset : offset + width]
            outputs = (
                traced_chunks(
                    batch, [tracers[c.document_id] for c in batch], summarizer
                )
                if trace
                else summarizer.summarize_chunks(batch)
            )

            if [(s.document_id, s.chunk_id) for s in outputs] != [
                (c.document_id, c.chunk_id) for c in batch
            ]:
                raise ValueError("Batch output membership/order changed")

            for output in outputs:
                summaries[output.document_id].append(output)

        for document in window:
            identifier = document.document_id
            tracer = tracers.get(identifier)
            final = merge_chunk_summaries(
                summaries[identifier],
                summarizer=summarizer,
                plan=plans[identifier],
                trace=tracer,
            )

            if tracer:
                tracer.complete()

            results.append(
                DocumentExecution(
                    final, plans[identifier], tuple(summaries[identifier])
                )
            )

    return tuple(results)
