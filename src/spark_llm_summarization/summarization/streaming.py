"""Stream ordered source chunks across report boundaries within a partition."""

from itertools import batched

from spark_llm_summarization.measurement.traces import DocumentTrace
from spark_llm_summarization.summarization.batching import traced_chunks
from spark_llm_summarization.summarization.chunking import chunk_document
from spark_llm_summarization.summarization.merge import (
    merge_chunk_summaries,
    validate_merge_plan,
)
from spark_llm_summarization.summarization.merge_batching import batch_report_merges
from spark_llm_summarization.summarization.workflow import DocumentExecution


def summarize_streaming_partition(
    documents,
    summarizer,
    *,
    plans,
    width,
    merge_width=1,
    max_source_tokens=2048,
    trace=None,
):
    """Fill each chunk batch from the stream, then finish the reports it completes."""
    if type(width) is not int or width < 1:
        raise ValueError("Chunk batch width must be a positive integer")

    if type(merge_width) is not int or merge_width < 1:
        raise ValueError("Merge batch width must be a positive integer")

    tracers, summaries = {}, {}

    def iter_chunks():
        for document in documents:
            identifier = document.document_id
            plan = plans[identifier]
            chunks = chunk_document(document, max_source_tokens=max_source_tokens)
            validate_merge_plan(plan, summarizer)

            if plan.document_id != identifier or plan.chunk_count != len(chunks):
                raise ValueError("Document source differs from frozen graph")

            summaries[identifier] = []
            if trace is not None:
                tracer = DocumentTrace(trace, plan)
                tracer.begin()
                tracers[identifier] = tracer

            yield from chunks

    results = []
    for batch in batched(iter_chunks(), width):
        outputs = (
            summarizer.summarize_chunks(batch)
            if trace is None
            else traced_chunks(batch, [tracers[c.document_id] for c in batch], summarizer)
        )
        if [(item.document_id, item.chunk_id) for item in outputs] != [
            (chunk.document_id, chunk.chunk_id) for chunk in batch
        ]:
            raise ValueError("Batch output membership/order changed")

        completed = []
        for output in outputs:
            identifier = output.document_id
            report_summaries = summaries[identifier]
            report_summaries.append(output)
            plan = plans[identifier]
            if len(report_summaries) < plan.chunk_count:
                continue

            completed.append(
                (plan, summaries.pop(identifier), tracers.pop(identifier, None))
            )

        if merge_width == 1:
            finals = []
            for plan, report_summaries, tracer in completed:
                final = merge_chunk_summaries(
                    report_summaries, summarizer=summarizer, plan=plan, trace=tracer
                )
                if tracer is not None:
                    tracer.complete()

                finals.append(final)
        else:
            finals = batch_report_merges(completed, summarizer, width=merge_width)

        for (plan, report_summaries, _), final in zip(completed, finals, strict=True):
            results.append(DocumentExecution(final, plan, tuple(report_summaries)))

    if summaries:
        raise ValueError("Chunk stream ended before all reports completed")

    return tuple(results)
