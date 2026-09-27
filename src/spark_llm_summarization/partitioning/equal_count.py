"""Equal-document-count partitioning baseline for issue #13."""

from __future__ import annotations

from collections.abc import Sequence

from spark_llm_summarization.models import PartitionAssignment, TokenizedDocument


def assign_equal_count(
    documents: Sequence[TokenizedDocument],
    *,
    partition_count: int,
    seed: int,
) -> tuple[PartitionAssignment, ...]:
    """Assign documents evenly by count after a deterministic seeded shuffle.

    Source-token counts are carried into ``PartitionAssignment`` only as
    metadata. They must not influence baseline assignment decisions.
    """
    raise NotImplementedError(
        "Issue #13: implement equal-document-count partitioning"
    )
