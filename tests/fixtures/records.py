"""Synthetic canonical records for component tests."""

from spark_llm_summarization.models import (
    Chunk,
    ChunkSummary,
    Document,
    TokenizedDocument,
)

DOCUMENTS = (
    Document(
        document_id="doc-a",
        source="synthetic",
        text="Alpha beta gamma delta.",
        reference_summary="Alpha summary.",
    ),
    Document(
        document_id="doc-b",
        source="synthetic",
        text="One two three four five six.",
        reference_summary="Number summary.",
    ),
    Document(
        document_id="doc-c",
        source="synthetic",
        text="Short document.",
        reference_summary="Short summary.",
    ),
)

TOKENIZED_DOCUMENTS = (
    TokenizedDocument(
        document_id="doc-a",
        token_ids=(101, 102, 103, 104),
    ),
    TokenizedDocument(
        document_id="doc-b",
        token_ids=(201, 202, 203, 204, 205, 206),
    ),
    TokenizedDocument(
        document_id="doc-c",
        token_ids=(301, 302),
    ),
)

CHUNKS = (
    Chunk(
        document_id="doc-a",
        chunk_id=0,
        token_ids=(101, 102),
    ),
    Chunk(
        document_id="doc-a",
        chunk_id=1,
        token_ids=(103, 104),
    ),
    Chunk(
        document_id="doc-b",
        chunk_id=0,
        token_ids=(201, 202, 203),
    ),
    Chunk(
        document_id="doc-b",
        chunk_id=1,
        token_ids=(204, 205, 206),
    ),
)

CHUNK_SUMMARIES = (
    ChunkSummary(
        document_id="doc-a",
        chunk_id=0,
        summary="Alpha first half.",
    ),
    ChunkSummary(
        document_id="doc-a",
        chunk_id=1,
        summary="Alpha second half.",
    ),
)
