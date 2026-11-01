"""Longest-first source-token-balanced partitioning."""

from __future__ import annotations

from collections.abc import Sequence
import heapq
import time

from spark_llm_summarization.models import PartitionAssignment, TokenizedDocument
from spark_llm_summarization.partitioning.validation import validate_documents


def assign_token_balanced(
    documents: Sequence[TokenizedDocument],
    *,
    partition_count: int,
    timings=None,
) -> tuple[PartitionAssignment, ...]:
    """Assign longest documents first to the partition with the fewest tokens.

    Break ties the same way on every run.
    """
    validate_documents(documents, partition_count)
    loads = [(0, partition) for partition in range(partition_count)]
    heapq.heapify(loads)
    result = []
    started = time.monotonic_ns()
    ordered = sorted(documents, key=lambda d: (-d.token_count, d.document_id))
    sorted_at = time.monotonic_ns()

    for document in ordered:
        total, partition = heapq.heappop(loads)
        result.append(
            PartitionAssignment(document.document_id, partition, document.token_count)
        )
        heapq.heappush(loads, (total + document.token_count, partition))

    if timings is not None:
        timings.update(
            sort_seconds=(sorted_at - started) / 1e9,
            greedy_assignment_seconds=(time.monotonic_ns() - sorted_at) / 1e9,
        )

    return tuple(result)
