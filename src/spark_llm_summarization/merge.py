"""Deterministic multi-step summary merging boundary for issue #18."""

from __future__ import annotations

from collections.abc import Callable, Sequence

from spark_llm_summarization.inference import TextSummarizer
from spark_llm_summarization.models import ChunkSummary, DocumentSummary

DEFAULT_MAX_SOURCE_TOKENS = 2048


def merge_chunk_summaries(
    summaries: Sequence[ChunkSummary],
    *,
    summarizer: TextSummarizer,
    count_tokens: Callable[[str], int],
    max_source_tokens: int = DEFAULT_MAX_SOURCE_TOKENS,
) -> DocumentSummary:
    """Merge one document's chunk summaries in deterministic chunk order.

    The #18 implementation must:
    - verify that all summaries belong to one document;
    - restore ascending ``chunk_id`` order;
    - form deterministic consecutive groups that fit the source-token budget;
    - call ``summarizer`` for each merge group;
    - repeat merge levels until one final document summary remains;
    - never truncate a merge input silently.
    """
    raise NotImplementedError(
        "Issue #18: implement deterministic multi-step summary merging"
    )
