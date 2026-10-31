"""Complete serial document work, shared by both Spark execution policies."""

from dataclasses import dataclass

from spark_llm_summarization.summarization.chunking import chunk_document
from spark_llm_summarization.summarization.merge import (
    build_merge_plan,
    merge_chunk_summaries,
    validate_merge_plan,
)
from spark_llm_summarization.models import ChunkSummary, DocumentSummary, MergePlan


@dataclass(frozen=True)
class DocumentExecution:
    summary: DocumentSummary
    plan: MergePlan
    chunk_summaries: tuple[ChunkSummary, ...]


def summarize_document(
    document, summarizer, *, max_source_tokens=2048, plan=None, trace=None
):
    chunks = chunk_document(document, max_source_tokens=max_source_tokens)

    if plan is None:
        plan = build_merge_plan(
            document.document_id,
            len(chunks),
            fan_in=summarizer.merge_fan_in,
            max_summary_tokens=summarizer.max_new_tokens,
        )

    if plan.document_id != document.document_id or plan.chunk_count != len(chunks):
        raise ValueError("Planned document/chunk membership differs from the source")

    validate_merge_plan(plan, summarizer)

    if trace is None:
        summaries = tuple(summarizer.summarize_chunk(chunk) for chunk in chunks)
    else:
        trace.begin()
        summaries = tuple(
            trace.call(
                f"chunk:{chunk.chunk_id}",
                (),
                summarizer,
                lambda chunk=chunk: summarizer.summarize_chunk(chunk),
            )
            for chunk in chunks
        )

    final = merge_chunk_summaries(
        summaries, summarizer=summarizer, plan=plan, trace=trace
    )

    if trace is not None:
        trace.complete()

    return DocumentExecution(final, plan, summaries)
