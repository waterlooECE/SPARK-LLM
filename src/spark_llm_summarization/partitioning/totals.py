from collections.abc import Sequence

from spark_llm_summarization.models import PartitionAssignment


def partition_token_totals(
    assignments: Sequence[PartitionAssignment],
    *,
    partition_count: int,
) -> tuple[int, ...]:
    """Return source-token totals in partition ID order, including empty partitions."""
    if type(partition_count) is not int or partition_count < 1:
        raise ValueError("partition_count must be positive")

    totals = [0] * partition_count

    for assignment in assignments:
        if (
            type(assignment.partition_id) is not int
            or not 0 <= assignment.partition_id < partition_count
        ):
            raise ValueError("partition_id is outside the configured range")

        if (
            type(assignment.source_token_count) is not int
            or assignment.source_token_count < 0
        ):
            raise ValueError("source_token_count must not be negative")

        totals[assignment.partition_id] += assignment.source_token_count

    return tuple(totals)
