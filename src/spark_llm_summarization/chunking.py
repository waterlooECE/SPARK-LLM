"""Deterministic source-token chunking boundary for issues #11 and #12."""

from __future__ import annotations

from spark_llm_summarization.models import Chunk, TokenizedDocument

DEFAULT_MAX_SOURCE_TOKENS = 2048


def chunk_document(
    document: TokenizedDocument,
    *,
    max_source_tokens: int = DEFAULT_MAX_SOURCE_TOKENS,
) -> tuple[Chunk, ...]:
    """Split a tokenized document into ordered, non-overlapping chunks.

    The implementation for #11/#12 must preserve every source token exactly
    once, assign zero-based ``chunk_id`` values, and preserve ``document_id``.
    """
    raise NotImplementedError("Issues #11/#12: implement deterministic chunking")
