from dataclasses import dataclass


@dataclass(frozen=True)
class Document:
    """One source document loaded from GovReport."""

    document_id: str
    source: str
    text: str
    reference_summary: str


@dataclass(frozen=True)
class TokenizedDocument:
    """Full, untruncated source-token representation of a document."""

    document_id: str
    token_ids: tuple[int, ...]

    @property
    def token_count(self) -> int:
        return len(self.token_ids)


@dataclass(frozen=True)
class Chunk:
    """One deterministic source-token chunk belonging to a document."""

    document_id: str
    chunk_id: int
    token_ids: tuple[int, ...]

    @property
    def token_count(self) -> int:
        return len(self.token_ids)


@dataclass(frozen=True)
class PartitionAssignment:
    """Document-to-Spark-partition assignment produced before execution."""

    document_id: str
    partition_id: int
    source_token_count: int


@dataclass(frozen=True)
class ChunkSummary:
    """LLM output for one source chunk."""

    document_id: str
    chunk_id: int
    summary: str


@dataclass(frozen=True)
class DocumentSummary:
    """Final merged summary for one source document."""

    document_id: str
    summary: str
