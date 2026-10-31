"""Token-native chat requests with explicit, worst-case context budgets."""

import hashlib

from spark_llm_summarization.models import SummaryPayload


class ContextBudgetError(ValueError):
    pass


def formatter_from_config(config, *, tokenizer=None):
    """CPU-side request planning using the same budgets as GPU inference."""
    if tokenizer is None:
        from spark_llm_summarization.data.tokenization import QwenTokenizer

        tokenizer = QwenTokenizer(
            model_name=config["model"]["name"],
            revision=config["model"]["revision"],
            cache_dir=config["cache"]["model_dir"] or None,
        ).backend

    return RequestFormatter(
        tokenizer,
        chunk_prompt=config["prompts"]["chunk"],
        merge_prompt=config["prompts"]["merge"],
        context_window=config["model"]["context_window"],
        max_new_tokens=config["generation"]["max_new_tokens"],
        max_chunk_source_tokens=config["chunking"]["max_source_tokens"],
        max_merge_source_tokens=config["merge"]["max_source_tokens"],
        separator=config["merge"]["separator"],
    )


def validate_payload(payload: SummaryPayload, max_tokens: int):
    if not isinstance(payload.summary, str) or not payload.summary.strip():
        raise ValueError("A summary must contain nonempty text")

    if (
        not isinstance(payload.token_ids, tuple)
        or not 0 < len(payload.token_ids) <= max_tokens
        or any(type(t) is not int or t < 0 for t in payload.token_ids)
    ):
        raise ValueError(
            "Summary payload is missing or exceeds its fixed output budget"
        )


class RequestFormatter:
    """Splice exact content token IDs between pinned chat-template wrappers.

    Summary tokens are not decoded/re-encoded for merging. Therefore each child
    costs at most max_new_tokens, regardless of its decoded byte length.
    """

    def __init__(
        self,
        tokenizer,
        *,
        chunk_prompt,
        merge_prompt,
        context_window=32768,
        max_new_tokens=256,
        max_chunk_source_tokens=2048,
        max_merge_source_tokens=32000,
        separator="\n\n",
    ):
        for value in (
            context_window,
            max_new_tokens,
            max_chunk_source_tokens,
            max_merge_source_tokens,
        ):
            if type(value) is not int or value <= 0:
                raise ValueError(
                    "Context, source and output budgets must be positive integers"
                )

        self.tokenizer = tokenizer
        self.vocabulary_size = len(tokenizer)
        self.context_window = context_window
        self.max_new_tokens = max_new_tokens
        self.source_limits = {
            "chunk": max_chunk_source_tokens,
            "merge": max_merge_source_tokens,
        }
        self.wrappers = {}
        marker = "SPARK_LLM_PAYLOAD_MARKER_6A014F"

        for stage, prompt in (("chunk", chunk_prompt), ("merge", merge_prompt)):
            if not isinstance(prompt, str) or not prompt.strip() or marker in prompt:
                raise ValueError(
                    "Prompt must be nonempty and must not contain the payload marker"
                )

            rendered = tokenizer.apply_chat_template(
                [{"role": "user", "content": prompt + "\n\n" + marker}],
                tokenize=False,
                add_generation_prompt=True,
            )

            if rendered.count(marker) != 1:
                raise ValueError("Chat template must preserve the payload exactly once")

            prefix, suffix = rendered.split(marker)
            self.wrappers[stage] = (self.encode(prefix), self.encode(suffix))

        if not separator:
            raise ValueError("Merge separator must be nonempty")

        self.separator_ids = self.encode(separator)

        if not self.separator_ids:
            raise ValueError("Merge separator must encode to at least one token")

        self.merge_payload_budget = min(
            max_merge_source_tokens,
            context_window - self.overhead("merge") - max_new_tokens,
        )
        gap = len(self.separator_ids)
        self.merge_fan_in = (self.merge_payload_budget + gap) // (max_new_tokens + gap)

        if self.merge_fan_in < 2:
            raise ContextBudgetError(
                "Context cannot fit two worst-case child summaries"
            )

        if (
            max_chunk_source_tokens + self.overhead("chunk") + max_new_tokens
            > context_window
        ):
            raise ContextBudgetError(
                "Source chunk, chat wrapper and output exceed context"
            )

    def encode(self, text):
        return tuple(
            self.tokenizer.encode(
                text, add_special_tokens=False, truncation=False, verbose=False
            )
        )

    def overhead(self, stage):
        return sum(map(len, self.wrappers[stage]))

    def format_tokens(self, token_ids, *, stage):
        if stage not in self.source_limits:
            raise ValueError(f"Unknown inference stage: {stage}")

        token_ids = tuple(token_ids)

        if not token_ids or any(
            type(t) is not int or not 0 <= t < self.vocabulary_size for t in token_ids
        ):
            raise ValueError("Payload must contain valid tokenizer IDs")

        prefix, suffix = self.wrappers[stage]

        if (
            len(token_ids) > self.source_limits[stage]
            or len(token_ids) + len(prefix) + len(suffix) + self.max_new_tokens
            > self.context_window
        ):
            raise ContextBudgetError(
                f"{stage} request exceeds source/context budget; input was not truncated"
            )

        return prefix + token_ids + suffix

    def join_summaries(self, summaries):
        if not 2 <= len(summaries) <= self.merge_fan_in:
            raise ContextBudgetError(
                "Merge node must have between two and the frozen fan-in children"
            )

        tokens = []
        for index, payload in enumerate(summaries):
            validate_payload(payload, self.max_new_tokens)

            if index:
                tokens.extend(self.separator_ids)

            tokens.extend(payload.token_ids)

        self.format_tokens(tokens, stage="merge")

        return tuple(tokens)

    def description(self):
        return {
            "payload_encoding": "direct_token_ids",
            "context_window": self.context_window,
            "max_new_tokens": self.max_new_tokens,
            "source_limits": self.source_limits,
            "wrapper_tokens": {s: self.overhead(s) for s in self.wrappers},
            "separator_tokens": len(self.separator_ids),
            "merge_fan_in": self.merge_fan_in,
            "template_sha256": hashlib.sha256(
                str(self.tokenizer.chat_template).encode()
            ).hexdigest(),
        }
