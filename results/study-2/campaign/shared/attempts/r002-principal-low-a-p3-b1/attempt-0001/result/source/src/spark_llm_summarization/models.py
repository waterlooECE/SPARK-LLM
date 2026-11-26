from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class InferenceMeasurement:
    """One logical generation row; time is shared by batch members, tokens exclude padding."""

    stage: Literal["chunk", "merge"]
    input_tokens: int
    generated_tokens: int
    generation_seconds: float
    eos_reached: bool = False
    hit_token_cap: bool = False
    payload_tokens: int = 0


@dataclass(frozen=True)
class Document:
    """One source document loaded from GovReport."""

    document_id: str
    source: str
    text: str
    reference_summary: str


@dataclass(frozen=True)
class TokenizedDocument:
    """All source tokens for one document."""

    document_id: str
    token_ids: tuple[int, ...]

    @property
    def token_count(self) -> int:
        return len(self.token_ids)


@dataclass(frozen=True)
class Chunk:
    """Consecutive source tokens, with chunks numbered from zero."""

    document_id: str
    chunk_id: int
    token_ids: tuple[int, ...]

    @property
    def token_count(self) -> int:
        return len(self.token_ids)


@dataclass(frozen=True)
class PartitionAssignment:
    """A document assigned to a Spark partition before execution."""

    document_id: str
    partition_id: int
    source_token_count: int


@dataclass(frozen=True)
class ChunkSummary:
    """LLM output for one source chunk."""

    document_id: str
    chunk_id: int
    summary: str
    token_ids: tuple[int, ...] | None = None


@dataclass(frozen=True)
class SummaryPayload:
    """Decoded output plus exact content tokens reused by subsequent merges."""

    summary: str
    token_ids: tuple[int, ...]


@dataclass(frozen=True)
class MergeNode:
    node_id: str
    predecessor_ids: tuple[str, ...]


@dataclass(frozen=True)
class MergePlan:
    """Source-derived topology; IDs are local to document_id."""

    document_id: str
    chunk_count: int
    fan_in: int
    max_summary_tokens: int
    nodes: tuple[MergeNode, ...]
    final_node_id: str


@dataclass(frozen=True)
class DocumentSummary:
    """Final merged summary for one source document."""

    document_id: str
    summary: str
