"""Shared Qwen tokenization boundary for issue #10."""

from __future__ import annotations

from spark_llm_summarization.models import Document, TokenizedDocument

DEFAULT_MODEL_NAME = "Qwen/Qwen2.5-1.5B-Instruct"
DEFAULT_MODEL_REVISION = "989aa7980e4cf806f80c7fef2b1adb7bc71aa306"


class QwenTokenizer:
    """Reusable tokenizer configured for the exact project model revision.

    The #10 implementation must load the Hugging Face tokenizer once per
    instance and reuse it for tokenization/counting calls.
    """

    def __init__(
        self,
        *,
        model_name: str = DEFAULT_MODEL_NAME,
        revision: str = DEFAULT_MODEL_REVISION,
        cache_dir: str | None = None,
    ) -> None:
        self.model_name = model_name
        self.revision = revision
        self.cache_dir = cache_dir

    def tokenize_text(self, text: str) -> tuple[int, ...]:
        """Return the complete, untruncated token sequence for ``text``."""
        raise NotImplementedError("Issue #10: implement Qwen tokenization")

    def count_tokens(self, text: str) -> int:
        """Return the complete source-token count for ``text``."""
        return len(self.tokenize_text(text))

    def tokenize_document(self, document: Document) -> TokenizedDocument:
        """Tokenize one canonical ``Document`` without truncation."""
        token_ids = self.tokenize_text(document.text)
        return TokenizedDocument(
            document_id=document.document_id,
            token_ids=token_ids,
        )
