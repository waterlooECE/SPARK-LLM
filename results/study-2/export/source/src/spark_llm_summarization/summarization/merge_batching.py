"""Batch independent merge requests from reports completed by one chunk batch."""

from collections import deque
from dataclasses import dataclass

from spark_llm_summarization.measurement.merge_batch_traces import traced_merge_requests
from spark_llm_summarization.measurement.traces import DocumentTrace
from spark_llm_summarization.models import (
    DocumentSummary,
    MergeNode,
    MergePlan,
    SummaryPayload,
)
from spark_llm_summarization.summarization.merge import validate_merge_plan
from spark_llm_summarization.summarization.prompting import validate_payload


@dataclass
class _ReportMerge:
    plan: MergePlan
    nodes: deque[MergeNode]
    available: dict[str, SummaryPayload]
    trace: DocumentTrace | None


def _merge_inputs(summaries, summarizer, plan):
    validate_merge_plan(plan, summarizer)
    if [(row.document_id, row.chunk_id) for row in summaries] != [
        (plan.document_id, index) for index in range(plan.chunk_count)
    ]:
        raise ValueError("Merge inputs differ from the report's ordered chunk graph")

    available = {}
    for summary in summaries:
        payload = SummaryPayload(summary.summary, summary.token_ids)
        validate_payload(payload, plan.max_summary_tokens)
        available[f"chunk:{summary.chunk_id}"] = payload

    return available


def _generate_merges(summarizer, inputs):
    return summarizer._generate_requests(
        [summarizer.formatter.join_summaries(payloads) for payloads in inputs],
        stage="merge",
        indexed_events=True,
    )


def batch_report_merges(reports, summarizer, *, width):
    """Return final summaries in report order while retaining each graph's order."""
    states = [
        _ReportMerge(
            plan,
            deque(plan.nodes),
            _merge_inputs(summaries, summarizer, plan),
            trace,
        )
        for plan, summaries, trace in reports
    ]
    ready = deque()
    for state in states:
        if state.nodes:
            ready.append(state)
        elif state.trace is not None:
            state.trace.complete()

    while ready:
        batch = [ready.popleft() for _ in range(min(width, len(ready)))]
        nodes = [state.nodes.popleft() for state in batch]
        inputs = [
            [state.available[key] for key in node.predecessor_ids]
            for state, node in zip(batch, nodes)
        ]

        if batch[0].trace is None:
            outputs = _generate_merges(summarizer, inputs)
        else:
            requests = [
                (state.trace, node.node_id, node.predecessor_ids)
                for state, node in zip(batch, nodes)
            ]
            outputs = traced_merge_requests(
                requests, summarizer, lambda: _generate_merges(summarizer, inputs)
            )

        for state, node, payload in zip(batch, nodes, outputs, strict=True):
            validate_payload(payload, state.plan.max_summary_tokens)
            state.available[node.node_id] = payload

            if state.nodes:
                ready.append(state)
            elif state.trace is not None:
                state.trace.complete()

    return tuple(
        DocumentSummary(
            state.plan.document_id, state.available[state.plan.final_node_id].summary
        )
        for state in states
    )
