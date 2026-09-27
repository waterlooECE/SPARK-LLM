"""Persistent Qwen summarization boundary for issue #17."""

from __future__ import annotations

from typing import Protocol

from spark_llm_summarization.models import Chunk, ChunkSummary

DEFAULT_MODEL_NAME = "Qwen/Qwen2.5-1.5B-Instruct"
DEFAULT_MODEL_REVISION = "989aa7980e4cf806f80c7fef2b1adb7bc71aa306"
DEFAULT_MAX_NEW_TOKENS = 256


class TextSummarizer(Protocol):
    """Minimal text-summarization interface consumed by merge logic."""

    def summarize_text(self, text: str) -> str:
        """Summarize one text input."""
        ...


class QwenSummarizer:
    """Persistent Qwen model wrapper.

    The #17 implementation must load one model/tokenizer pair per instance.
    Spark execution must create one persistent instance per GPU worker process
    and reuse it for multiple chunk/merge calls.
    """

    def __init__(
        self,
        *,
        model_name: str = DEFAULT_MODEL_NAME,
        revision: str = DEFAULT_MODEL_REVISION,
        max_new_tokens: int = DEFAULT_MAX_NEW_TOKENS,
        cache_dir: str | None = None,
    ) -> None:
        self.model_name = model_name
        self.revision = revision
        self.max_new_tokens = max_new_tokens
        self.cache_dir = cache_dir

    def summarize_text(self, text: str) -> str:
        """Summarize one text input with the configured Qwen model."""
        raise NotImplementedError("Issue #17: implement persistent Qwen inference")

    def summarize_chunk(self, chunk: Chunk) -> ChunkSummary:
        """Summarize one ``Chunk`` while preserving document/chunk identity."""
        raise NotImplementedError("Issue #17: implement chunk summarization")
