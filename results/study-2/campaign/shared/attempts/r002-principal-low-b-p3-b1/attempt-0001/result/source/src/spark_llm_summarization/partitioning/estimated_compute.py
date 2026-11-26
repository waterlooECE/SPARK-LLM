"""Longest-first placement using fixed, source-derived cost predictions."""

import heapq
import math
import time

from spark_llm_summarization.models import PartitionAssignment
from spark_llm_summarization.partitioning.validation import (
    validate_assignments,
    validate_documents,
)


def assign_estimated_compute(documents, predictions, *, partition_count, timings=None):
    validate_documents(documents, partition_count)

    if set(predictions) != {document.document_id for document in documents}:
        raise ValueError("Expected one compute estimate per document")

    if any(
        type(value) not in (int, float) or not math.isfinite(value) or value <= 0
        for value in predictions.values()
    ):
        raise ValueError("Compute estimates must be finite and positive")

    loads = [(0.0, partition) for partition in range(partition_count)]
    heapq.heapify(loads)
    started = time.monotonic_ns()
    ordered = sorted(
        documents, key=lambda row: (-predictions[row.document_id], row.document_id)
    )
    sorted_at = time.monotonic_ns()
    assignments = []

    for document in ordered:
        total, partition = heapq.heappop(loads)
        assignments.append(
            PartitionAssignment(document.document_id, partition, document.token_count)
        )
        heapq.heappush(loads, (total + predictions[document.document_id], partition))

    if timings is not None:
        timings.update(
            sort_seconds=(sorted_at - started) / 1e9,
            greedy_assignment_seconds=(time.monotonic_ns() - sorted_at) / 1e9,
        )

    validate_assignments(documents, assignments, partition_count=partition_count)

    return tuple(assignments)
