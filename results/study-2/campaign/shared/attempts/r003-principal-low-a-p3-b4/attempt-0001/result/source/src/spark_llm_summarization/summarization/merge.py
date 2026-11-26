"""Source-derived ordered merge graphs; generated lengths never change topology."""

from __future__ import annotations

from collections.abc import Sequence

from spark_llm_summarization.models import (
    ChunkSummary,
    DocumentSummary,
    MergeNode,
    MergePlan,
    SummaryPayload,
)
from spark_llm_summarization.summarization.prompting import validate_payload

DEFAULT_MAX_SOURCE_TOKENS = 32000


def build_merge_plan(
    document_id: str, chunk_count: int, *, fan_in: int, max_summary_tokens: int = 256
) -> MergePlan:
    if not isinstance(document_id, str) or not document_id:
        raise ValueError("Document ID must be nonempty")

    if type(chunk_count) is not int or chunk_count < 1:
        raise ValueError("A document must have at least one source chunk")

    if type(fan_in) is not int or fan_in < 2:
        raise ValueError("Merge fan-in must be at least two")

    if type(max_summary_tokens) is not int or max_summary_tokens < 1:
        raise ValueError("Output budget must be positive")

    current = [f"chunk:{i}" for i in range(chunk_count)]
    nodes = []
    level = 0
    while len(current) > 1:
        next_level = []
        for start in range(0, len(current), fan_in):
            group = tuple(current[start : start + fan_in])

            if len(group) == 1:
                next_level.append(group[0])
            else:
                node = MergeNode(f"merge:{level}:{start // fan_in}", group)
                nodes.append(node)
                next_level.append(node.node_id)

        current = next_level
        level += 1

    return MergePlan(
        document_id, chunk_count, fan_in, max_summary_tokens, tuple(nodes), current[0]
    )


def validate_merge_plan(plan, summarizer):
    canonical = build_merge_plan(
        plan.document_id,
        plan.chunk_count,
        fan_in=plan.fan_in,
        max_summary_tokens=plan.max_summary_tokens,
    )

    if plan != canonical:
        raise ValueError("Merge plan differs from its source-derived topology")

    if (
        plan.fan_in > summarizer.merge_fan_in
        or plan.max_summary_tokens != summarizer.max_new_tokens
    ):
        raise ValueError("Merge plan and inference budgets differ")


def merge_chunk_summaries(
    summaries: Sequence[ChunkSummary],
    *,
    summarizer,
    plan: MergePlan,
    trace=None,
) -> DocumentSummary:
    """Execute the predeclared graph after validating every expected leaf."""
    validate_merge_plan(plan, summarizer)
    expected = set(range(plan.chunk_count))
    actual = [s.chunk_id for s in summaries]

    if len(actual) != plan.chunk_count or set(actual) != expected:
        raise ValueError("Missing, duplicate or unexpected chunk summaries")

    available = {}

    for summary in summaries:
        if summary.document_id != plan.document_id or type(summary.chunk_id) is not int:
            raise ValueError("Mixed document IDs or invalid chunk identity")

        payload = SummaryPayload(summary.summary, summary.token_ids)
        validate_payload(payload, plan.max_summary_tokens)
        available[f"chunk:{summary.chunk_id}"] = payload

    for node in plan.nodes:
        operation = lambda: summarizer.summarize_merge(
            [available[key] for key in node.predecessor_ids]
        )
        payload = (
            operation()
            if trace is None
            else trace.call(node.node_id, node.predecessor_ids, summarizer, operation)
        )
        validate_payload(payload, plan.max_summary_tokens)
        available[node.node_id] = payload

    return DocumentSummary(plan.document_id, available[plan.final_node_id].summary)
