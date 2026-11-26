"""Consecutive fixed-size source chunks with deterministic IDs and no overlap."""

from __future__ import annotations

from spark_llm_summarization.models import Chunk, TokenizedDocument

DEFAULT_MAX_SOURCE_TOKENS = 2048


def chunk_document(
    document: TokenizedDocument,
    *,
    max_source_tokens: int = DEFAULT_MAX_SOURCE_TOKENS,
) -> tuple[Chunk, ...]:
    """Split a tokenized document into ordered, non-overlapping chunks.

    Keep every source token exactly once and preserve ``document_id``.
    Number chunks from zero.
    """
    if type(max_source_tokens) is not int or max_source_tokens <= 0:
        raise ValueError("Chunk size must be a positive integer")

    if not isinstance(document.document_id, str) or not document.document_id:
        raise ValueError("Document ID must be nonempty")

    if any(type(token) is not int or token < 0 for token in document.token_ids):
        raise ValueError("Source tokens must be nonnegative integer IDs")

    return tuple(
        Chunk(
            document.document_id,
            index // max_source_tokens,
            tuple(document.token_ids[index : index + max_source_tokens]),
        )
        for index in range(0, document.token_count, max_source_tokens)
    )
