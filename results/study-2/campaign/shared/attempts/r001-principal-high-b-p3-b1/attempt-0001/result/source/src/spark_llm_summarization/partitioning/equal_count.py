"""Seeded equal-document-count partitioning."""

from __future__ import annotations

from collections.abc import Sequence
import random

from spark_llm_summarization.models import PartitionAssignment, TokenizedDocument
from spark_llm_summarization.partitioning.validation import validate_documents


def assign_equal_count(
    documents: Sequence[TokenizedDocument],
    *,
    partition_count: int,
    seed: int,
) -> tuple[PartitionAssignment, ...]:
    """Shuffle with ``seed``, then split documents evenly by count.

    Record token counts in the result, but do not use them for assignment.
    """
    validate_documents(documents, partition_count)

    if type(seed) is not int:
        raise ValueError("Seed must be an integer")

    ordered = sorted(documents, key=lambda document: document.document_id)
    random.Random(seed).shuffle(ordered)

    return tuple(
        PartitionAssignment(
            document.document_id, index % partition_count, document.token_count
        )
        for index, document in enumerate(ordered)
    )
