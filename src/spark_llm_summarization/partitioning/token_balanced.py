"""Source-token-balanced partitioning policy for issue #14."""

from __future__ import annotations

from collections.abc import Sequence

from spark_llm_summarization.models import PartitionAssignment, TokenizedDocument


def assign_token_balanced(
    documents: Sequence[TokenizedDocument],
    *,
    partition_count: int,
) -> tuple[PartitionAssignment, ...]:
    """Assign longest documents first to the currently lightest partition.

    The implementation must use deterministic tie-breaking for equal document
    lengths and equal partition loads.
    """
    raise NotImplementedError(
        "Issue #14: implement source-token-balanced partitioning"
    )
