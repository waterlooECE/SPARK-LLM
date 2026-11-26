"""Pinned, lossless source tokenization, with no model or GPU dependency."""

from __future__ import annotations

from spark_llm_summarization.models import Document, TokenizedDocument

DEFAULT_MODEL_NAME = "Qwen/Qwen2.5-1.5B-Instruct"
DEFAULT_MODEL_REVISION = "989aa7980e4cf806f80c7fef2b1adb7bc71aa306"


class QwenTokenizer:
    """Load the specified tokenizer revision once per instance and reuse it."""

    def __init__(
        self,
        *,
        model_name: str = DEFAULT_MODEL_NAME,
        revision: str = DEFAULT_MODEL_REVISION,
        cache_dir: str | None = None,
        local_files_only: bool = True,
    ) -> None:
        self.model_name = model_name
        self.revision = revision
        self.cache_dir = cache_dir
        self.local_files_only = local_files_only
        self._tokenizer = None

    @property
    def backend(self):
        """The shared pinned tokenizer, loaded lazily without model weights."""
        if self._tokenizer is None:
            from transformers import AutoTokenizer

            self._tokenizer = AutoTokenizer.from_pretrained(
                self.model_name,
                revision=self.revision,
                cache_dir=self.cache_dir,
                local_files_only=self.local_files_only,
                use_fast=True,
            )

        return self._tokenizer

    def tokenize_text(self, text: str) -> tuple[int, ...]:
        """Return all tokens without cutting the input."""
        if not isinstance(text, str):
            raise TypeError("Source text must be a string")

        return tuple(
            self.backend.encode(
                text, add_special_tokens=False, truncation=False, verbose=False
            )
        )

    def count_tokens(self, text: str) -> int:
        return len(self.tokenize_text(text))

    def tokenize_document(self, document: Document) -> TokenizedDocument:
        token_ids = self.tokenize_text(document.text)

        return TokenizedDocument(
            document_id=document.document_id,
            token_ids=token_ids,
        )
