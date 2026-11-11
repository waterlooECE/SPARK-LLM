"""Offline CPU adapter around the unchanged LongDocFACTScore 1.0.0 method."""

from importlib import metadata
import math
import os
from pathlib import Path
import platform
import warnings

from ..artifacts import file_sha256
from .longdoc_assets import UPSTREAM_SOURCE_SHA256, text_sha256, verify_assets


class _AuditedEncoder:
    def __init__(self, model):
        self.model = model
        self.cache = {}
        self.audit = None

    def encode(self, texts, **kwargs):
        is_summary = isinstance(texts, str)
        values = [texts] if is_summary else list(texts)
        if not values:
            raise ValueError("Sentence tokenizer produced no source sentences")

        lengths = [
            len(ids)
            for ids in self.model.tokenizer(
                values, truncation=False, add_special_tokens=True
            )["input_ids"]
        ]
        limit = self.model.max_seq_length
        kind = "summary" if is_summary else "source"
        key = (is_summary, tuple(values))
        self.audit["embedding_calls"].append(
            dict(
                kind=kind,
                sentences=len(values),
                token_limit=limit,
                truncated_sentence_indices=[
                    index for index, length in enumerate(lengths) if length > limit
                ],
                untruncated_token_counts=lengths,
                reused_embeddings=key in self.cache,
            )
        )
        if key not in self.cache:
            self.cache[key] = self.model.encode(texts, **kwargs)
        return self.cache[key]


class LongDocBackend:
    """Preserve upstream retrieval and BART scoring, exposing its input limits.

    No constructor is allowed to resolve an unpinned Hub alias. The upstream
    objects are populated with explicit local models, then their original
    score_src_hyp_long and bart_score methods perform the calculation.
    """

    def __init__(self, assets: Path, *, threads: int = 2):
        if threads < 1:
            raise ValueError("CPU thread count must be positive")

        self.assets = assets.resolve()
        self.asset_manifest = verify_assets(self.assets)
        for name in ("HF_HUB_OFFLINE", "TRANSFORMERS_OFFLINE"):
            os.environ[name] = "1"
        os.environ["TOKENIZERS_PARALLELISM"] = "false"

        import nltk
        import torch
        from sentence_transformers import SentenceTransformer
        from transformers import BartForConditionalGeneration, BartTokenizer

        with warnings.catch_warnings():
            from longdocfactscore import ldfacts

        if (
            metadata.version("longdocfactscore") != "1.0.0"
            or file_sha256(Path(ldfacts.__file__)) != UPSTREAM_SOURCE_SHA256
        ):
            raise ValueError("LongDocFACTScore source differs from the pinned wheel")

        torch.set_num_threads(threads)
        nltk.data.path[:] = [str(self.assets / "nltk_data")]
        self.sentence_tokenizer = nltk.tokenize.PunktTokenizer("english")
        self.encoder = _AuditedEncoder(
            SentenceTransformer(
                str(self.assets / "embedding"),
                device="cpu",
                local_files_only=True,
                trust_remote_code=False,
            )
        )

        metric = ldfacts.BARTScore.__new__(ldfacts.BARTScore)
        metric.device = "cpu"
        metric.max_length = 1024
        metric.tokenizer = BartTokenizer.from_pretrained(
            self.assets / "bart", local_files_only=True
        )
        metric.model = BartForConditionalGeneration.from_pretrained(
            self.assets / "bart", local_files_only=True, trust_remote_code=False
        )
        metric.model.eval()
        metric.model.to("cpu")
        metric.loss_fct = torch.nn.NLLLoss(
            reduction="none", ignore_index=metric.model.config.pad_token_id
        )
        metric.lsm = torch.nn.LogSoftmax(dim=1)

        self.upstream = ldfacts.LongDocFACTScore.__new__(ldfacts.LongDocFACTScore)
        self.upstream.device = "cpu"
        self.upstream.sent_model = self.encoder
        self.upstream.metric = metric
        self.upstream.metric_function = self._score_candidates
        self._surrounding = self.upstream.get_surrounding_sentences
        self.upstream.get_surrounding_sentences = self._record_context
        self.pending_contexts = []
        self.last_audit = None

    def metadata(self) -> dict:
        import torch

        names = (
            "longdocfactscore", "torch", "transformers", "sentence-transformers",
            "huggingface-hub", "nltk", "numpy", "pandas",
        )
        return dict(
            device="cpu",
            cpu_threads=torch.get_num_threads(),
            python=platform.python_version(),
            platform=platform.platform(),
            packages={name: metadata.version(name) for name in names},
            models=self.asset_manifest["models"],
            assets_sha256=file_sha256(self.assets / "assets.json"),
            upstream_source_sha256=UPSTREAM_SOURCE_SHA256,
            adapter_sha256=file_sha256(Path(__file__)),
            embedding_token_limit=self.encoder.model.max_seq_length,
            bart_token_limit=self.upstream.metric.max_length,
            retrieval_candidates=3,
            aggregation="mean_of_best_candidate_bart_score_per_summary_sentence",
        )

    def _record_context(self, sentences, index):
        text = self._surrounding(sentences, index)
        self.pending_contexts.append(
            dict(center_source_sentence=int(index), text=text, sha256=text_sha256(text))
        )
        return text

    def _score_candidates(self, sources, targets):
        tokenizer = self.upstream.metric.tokenizer
        source_lengths = [
            len(ids) for ids in tokenizer(sources, truncation=False)["input_ids"]
        ]
        target_lengths = [
            len(ids) for ids in tokenizer(targets, truncation=False)["input_ids"]
        ]
        if len(self.pending_contexts) != len(sources):
            raise ValueError("Retrieved source contexts do not match the scoring batch")

        sentence = dict(
            summary_sentence=targets[0],
            source_candidates=self.pending_contexts,
            source_token_counts=source_lengths,
            target_token_counts=target_lengths,
            source_truncated=[length > 1024 for length in source_lengths],
            target_truncated=[length > 1024 for length in target_lengths],
        )
        self.last_audit["sentences"].append(sentence)
        self.pending_contexts = []

        # Upstream can raise SystemExit(0) after RuntimeError. The pilot runner
        # records that as a failed observation rather than a successful process.
        scores = self.upstream.metric.bart_score(sources, targets)
        if len(scores) != len(sources) or any(not math.isfinite(x) for x in scores):
            raise ValueError("BARTScore returned incomplete or nonfinite candidates")

        sentence["candidate_scores"] = scores
        sentence["best_candidate"] = max(range(len(scores)), key=scores.__getitem__)
        return scores

    def score(self, source: str, summary: str) -> dict:
        import torch

        spans = list(self.sentence_tokenizer.span_tokenize(source))
        self.last_audit = dict(
            source_sentences=len(spans),
            source_sentence_spans=[list(span) for span in spans],
            summary_sentences=len(self.sentence_tokenizer.tokenize(summary)),
            embedding_calls=[],
            sentences=[],
        )
        self.encoder.audit = self.last_audit
        self.pending_contexts = []
        if not spans or not self.last_audit["summary_sentences"]:
            raise ValueError("No source or summary sentences to evaluate")

        with torch.inference_mode():
            values = self.upstream.score_src_hyp_long([source], [summary])

        if len(values) != 1 or not math.isfinite(float(values[0])):
            raise ValueError("LongDocFACTScore returned no finite summary score")

        if len(self.last_audit["sentences"]) != self.last_audit["summary_sentences"]:
            raise ValueError("Not every summary sentence received a score")

        calls = self.last_audit["embedding_calls"]
        sentences = self.last_audit["sentences"]
        truncation = dict(
            source_embedding_sentences=sum(
                len(call["truncated_sentence_indices"])
                for call in calls if call["kind"] == "source"
            ),
            summary_embedding_sentences=sum(
                len(call["truncated_sentence_indices"])
                for call in calls if call["kind"] == "summary"
            ),
            bart_source_candidates=sum(sum(row["source_truncated"]) for row in sentences),
            bart_targets=sum(sum(row["target_truncated"]) for row in sentences),
        )
        return dict(
            score=float(values[0]),
            truncation=truncation,
            has_truncation=any(truncation.values()),
            audit=self.last_audit,
        )
