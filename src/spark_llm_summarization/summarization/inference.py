"""Persistent Qwen inference with exact token batches and GPU ownership."""

from __future__ import annotations

from collections.abc import Callable
import fcntl
import gc
import json
import os
import socket
import stat
import subprocess
import threading
import time
import uuid

from spark_llm_summarization.models import (
    Chunk,
    ChunkSummary,
    InferenceMeasurement,
    SummaryPayload,
)
from spark_llm_summarization.summarization.prompting import (
    RequestFormatter,
    validate_payload,
)
from spark_llm_summarization.data.tokenization import QwenTokenizer
from spark_llm_summarization.config import weight_format
from spark_llm_summarization.summarization.loading import load_model

DEFAULT_MODEL_NAME = "Qwen/Qwen2.5-1.5B-Instruct"
DEFAULT_MODEL_REVISION = "989aa7980e4cf806f80c7fef2b1adb7bc71aa306"
DEFAULT_MAX_NEW_TOKENS = 256
DEFAULT_CHUNK_PROMPT = "Summarize the following report excerpt. Preserve the main findings and key facts. Return only the summary."
DEFAULT_MERGE_PROMPT = "Combine the following ordered summaries into one concise report summary. Preserve the main findings and key facts, and remove repetition. Return only the summary."


def generated_payload(token_ids, *, eos_ids, special_ids, max_new_tokens):
    """Count through first EOS, excluding batch filler; retain exact content IDs."""
    if not 0 < len(token_ids) <= max_new_tokens:
        raise ValueError("Generated output is empty or exceeds the declared cap")

    active = []
    eos_reached = False

    for token in token_ids:
        active.append(token)

        if token in eos_ids:
            eos_reached = True
            break

    payload = tuple(token for token in active if token not in special_ids)

    return (
        payload,
        len(active),
        eos_reached,
        not eos_reached and len(active) == max_new_tokens,
    )


class QwenSummarizer:
    """Load one model and tokenizer per instance.

    Reuse one instance per GPU worker process for chunk and merge calls.
    """

    def __init__(
        self,
        *,
        model_name: str = DEFAULT_MODEL_NAME,
        revision: str = DEFAULT_MODEL_REVISION,
        max_new_tokens: int = DEFAULT_MAX_NEW_TOKENS,
        cache_dir: str | None = None,
        attention_implementation: str = "sdpa",
        chunk_prompt: str = DEFAULT_CHUNK_PROMPT,
        merge_prompt: str = DEFAULT_MERGE_PROMPT,
        on_measurement: Callable[[InferenceMeasurement], None] | None = None,
        context_window: int = 32768,
        max_chunk_source_tokens: int = 2048,
        max_merge_source_tokens: int = 32000,
        separator: str = "\n\n",
        cpu_threads: int = 1,
        weight_format: str = "fp16",
    ) -> None:
        if weight_format not in {"fp16", "nf4"}:
            raise ValueError("Unsupported weight format")

        self.model_name = model_name
        self.revision = revision
        self.max_new_tokens = max_new_tokens
        self.cache_dir = cache_dir
        self.attention_implementation = attention_implementation
        self.chunk_prompt = chunk_prompt
        self.merge_prompt = merge_prompt
        self.on_measurement = on_measurement
        self.on_event = None
        self.model_load_seconds: float | None = None
        self.context_window = context_window
        self.max_chunk_source_tokens = max_chunk_source_tokens
        self.max_merge_source_tokens = max_merge_source_tokens
        self.separator = separator
        self.cpu_threads = cpu_threads
        self.weight_format = weight_format
        self.inference_identity = None
        self.model_load_count = 0
        self.model_instance_id = None
        self.gpu_uuid = None
        self._owner_pid = os.getpid()
        self._tokenizer = QwenTokenizer(
            model_name=model_name, revision=revision, cache_dir=cache_dir
        )
        self._formatter = None
        self._model = None
        self._lease_fd = None
        self._generation_lock = threading.Lock()

    @property
    def formatter(self):
        if self._formatter is None:
            self._formatter = RequestFormatter(
                self._tokenizer.backend,
                chunk_prompt=self.chunk_prompt,
                merge_prompt=self.merge_prompt,
                context_window=self.context_window,
                max_new_tokens=self.max_new_tokens,
                max_chunk_source_tokens=self.max_chunk_source_tokens,
                max_merge_source_tokens=self.max_merge_source_tokens,
                separator=self.separator,
            )

        return self._formatter

    @property
    def merge_fan_in(self):
        return self.formatter.merge_fan_in

    def _ensure_model(self):
        """Load the process-owned model after acquiring the exclusive GPU lease.

        A competing Python process must fail the lease before loading a replica.
        """
        if os.getpid() != self._owner_pid:
            raise RuntimeError(
                "Create the summarizer in its GPU worker process; do not ship model objects"
            )

        if self._model is not None:
            return

        import torch

        if not torch.cuda.is_available() or torch.cuda.device_count() != 1:
            raise RuntimeError(
                "Exactly one visible CUDA GPU is required; CPU fallback is forbidden"
            )

        path = f"/tmp/spark-llm-gpu-{os.getuid()}-0.lock"
        fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)

        try:
            info = os.fstat(fd)

            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid():
                raise RuntimeError("GPU ownership lock is not an owned regular file")

            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BaseException:
            os.close(fd)
            raise RuntimeError(
                "GPU already has a project model owner, or its ownership lock is invalid"
            ) from None

        self._lease_fd = fd

        try:
            self._event("model_load_started")
            torch.set_num_threads(self.cpu_threads)
            torch.cuda.set_device(0)
            torch.cuda.synchronize()
            started = time.perf_counter()
            self._model, self.inference_identity = load_model(
                model_name=self.model_name,
                revision=self.revision,
                cache_dir=self.cache_dir,
                attention_implementation=self.attention_implementation,
                weight_format=self.weight_format,
            )
            torch.cuda.synchronize()

            if self.context_window > self._model.config.max_position_embeddings:
                raise ValueError(
                    "Configured context exceeds the pinned model's native limit"
                )

            self.model_load_seconds = time.perf_counter() - started
            self.gpu_uuid = subprocess.check_output(
                ["nvidia-smi", "--query-gpu=uuid", "--format=csv,noheader"],
                text=True,
            ).strip()

            if not self.gpu_uuid.startswith("GPU-") or "\n" in self.gpu_uuid:
                raise RuntimeError("Expected one physical GPU identity")

            self.model_instance_id = uuid.uuid4().hex
            self.model_load_count += 1
            self._event("model_load_finished", model_identity=self.identity())
        except BaseException:
            self._model = None
            gc.collect()
            torch.cuda.empty_cache()
            os.close(self._lease_fd)
            self._lease_fd = None
            raise

    def _event(self, event, **fields):
        if self.on_event is not None:
            self.on_event(event, fields)

    def _generate_requests(
        self, payloads, *, stage, indexed_events=False, force_output_limit=False
    ):
        """Generate one tensor batch, preserving per-request events and token counts."""
        requests = [
            self.formatter.format_tokens(tokens, stage=stage) for tokens in payloads
        ]
        ids, masks = left_pad_requests(requests, self.formatter.tokenizer.pad_token_id)
        width = len(requests)

        def emit(kind, index, **fields):
            if indexed_events:
                fields["row_index"] = index

            self._event(kind, **fields)

        for index, (payload, request) in enumerate(zip(payloads, requests)):
            emit(
                "request_prepared",
                index,
                stage=stage,
                input_tokens=len(request),
                payload_input_tokens=len(payload),
                prompt_tokens=len(request) - len(payload),
                separator_tokens=len(self.formatter.separator_ids),
                batch_width=width,
                padding_tokens=len(ids[index]) - len(request),
            )

        with self._generation_lock:
            self._ensure_model()
            import torch
            from transformers import GenerationConfig

            eos = self._model.generation_config.eos_token_id

            if eos is None:
                eos = self.formatter.tokenizer.eos_token_id

            eos_ids = tuple(eos) if isinstance(eos, (list, tuple)) else (eos,)
            generation = GenerationConfig(
                do_sample=False,
                num_beams=1,
                max_new_tokens=self.max_new_tokens,
                min_new_tokens=self.max_new_tokens if force_output_limit else 0,
                use_cache=True,
                eos_token_id=list(eos_ids),
                pad_token_id=self.formatter.tokenizer.pad_token_id,
            )
            inputs = torch.tensor(ids, device="cuda", dtype=torch.long)
            mask = torch.tensor(masks, device="cuda", dtype=torch.long)
            torch.cuda.synchronize()
            torch.cuda.reset_peak_memory_stats()
            for index in range(width):
                emit("gpu_execution_started", index)

            started = time.perf_counter()
            with torch.inference_mode():
                output = self._model.generate(
                    inputs, attention_mask=mask, generation_config=generation
                )

            torch.cuda.synchronize()
            elapsed = time.perf_counter() - started
            allocated = torch.cuda.max_memory_allocated()
            reserved = torch.cuda.max_memory_reserved()
            for index in range(width):
                emit(
                    "gpu_execution_finished",
                    index,
                    generation_seconds=elapsed,
                    peak_allocated_bytes=allocated,
                    peak_reserved_bytes=reserved,
                )

            results = []
            special_ids = set(self.formatter.tokenizer.all_special_ids)
            for index, request in enumerate(requests):
                raw = output[index, len(ids[index]) :].tolist()
                payload, count, eos_reached, cap_hit = generated_payload(
                    raw,
                    eos_ids=eos_ids,
                    special_ids=special_ids,
                    max_new_tokens=self.max_new_tokens,
                )
                text = self.formatter.tokenizer.decode(
                    payload,
                    skip_special_tokens=False,
                    clean_up_tokenization_spaces=False,
                ).strip()
                result = SummaryPayload(text, payload)
                validate_payload(result, self.max_new_tokens)
                emit(
                    "output_available",
                    index,
                    generated_tokens=count,
                    payload_tokens=len(payload),
                    eos_reached=eos_reached,
                    hit_token_cap=cap_hit,
                    eos_inactive_slots=len(raw) - count,
                )

                if self.on_measurement is not None:
                    self.on_measurement(
                        InferenceMeasurement(
                            stage,
                            len(request),
                            count,
                            elapsed,
                            eos_reached,
                            cap_hit,
                            len(payload),
                        )
                    )

                results.append(result)

            return tuple(results)

    def _generate_payload(self, token_ids, *, stage, force_output_limit=False):
        return self._generate_requests(
            (token_ids,),
            stage=stage,
            force_output_limit=force_output_limit,
        )[0]

    def summarize_chunks(self, chunks, *, force_output_limit=False):
        """Generate a left-padded tensor batch and restore the original chunk IDs."""
        chunks = tuple(chunks)
        identifiers = [(chunk.document_id, chunk.chunk_id) for chunk in chunks]

        if not chunks or len(set(identifiers)) != len(chunks):
            raise ValueError("Batch must contain distinct chunks")

        if any(
            not isinstance(document_id, str)
            or not document_id
            or type(chunk_id) is not int
            or chunk_id < 0
            for document_id, chunk_id in identifiers
        ):
            raise ValueError("Batch chunks require valid document/chunk IDs")

        results = self._generate_requests(
            [chunk.token_ids for chunk in chunks],
            stage="chunk",
            indexed_events=True,
            force_output_limit=force_output_limit,
        )

        return tuple(
            ChunkSummary(
                chunk.document_id, chunk.chunk_id, result.summary, result.token_ids
            )
            for chunk, result in zip(chunks, results)
        )

    def summarize_merge(self, summaries) -> SummaryPayload:
        return self._generate_payload(
            self.formatter.join_summaries(summaries), stage="merge"
        )

    def summarize_chunk(self, chunk: Chunk) -> ChunkSummary:
        """Keep the input document and chunk IDs in the summary."""
        if (
            not isinstance(chunk.document_id, str)
            or not chunk.document_id
            or type(chunk.chunk_id) is not int
            or chunk.chunk_id < 0
        ):
            raise ValueError(
                "Chunk must have a valid document ID and nonnegative integer chunk ID"
            )

        payload = self._generate_payload(chunk.token_ids, stage="chunk")

        return ChunkSummary(
            chunk.document_id, chunk.chunk_id, payload.summary, payload.token_ids
        )

    def identity(self):
        identity = {
            "host": socket.gethostname().split(".")[0],
            "pid": self._owner_pid,
            "gpu_uuid": self.gpu_uuid,
            "model_instance_id": self.model_instance_id,
            "model_load_count": self.model_load_count,
            "model_load_seconds": self.model_load_seconds,
        }

        if self.inference_identity is not None:
            identity["inference"] = self.inference_identity

        return identity

    def initialize(self):
        """Load the process-owned replica explicitly during worker allocation."""
        with self._generation_lock:
            self._ensure_model()

        return self.identity()

    def close(self):
        with self._generation_lock:
            if self._model is not None:
                import torch

                self._model = None
                gc.collect()
                torch.cuda.empty_cache()

            if self._lease_fd is not None:
                os.close(self._lease_fd)
                self._lease_fd = None


_worker_instance = None
_worker_settings = None
_worker_lock = threading.Lock()


def get_worker_summarizer(config, *, on_measurement=None):
    """Reuse the process-owned instance across documents and Spark tasks."""
    global _worker_instance, _worker_settings
    settings = {
        key: config[key]
        for key in ("model", "chunking", "generation", "merge", "prompts", "cache")
    }
    settings["cpu_threads"] = config["execution"]["cpu_threads"]
    key = json.dumps(settings, sort_keys=True)

    with _worker_lock:
        if _worker_instance is not None and key != _worker_settings:
            raise RuntimeError(
                "Worker inference settings changed; close its existing replica first"
            )

        if _worker_instance is None:
            _worker_instance = QwenSummarizer(
                model_name=config["model"]["name"],
                revision=config["model"]["revision"],
                cache_dir=config["cache"]["model_dir"] or None,
                max_new_tokens=config["generation"]["max_new_tokens"],
                attention_implementation=config["model"]["attention_implementation"],
                chunk_prompt=config["prompts"]["chunk"],
                merge_prompt=config["prompts"]["merge"],
                context_window=config["model"]["context_window"],
                max_chunk_source_tokens=config["chunking"]["max_source_tokens"],
                max_merge_source_tokens=config["merge"]["max_source_tokens"],
                separator=config["merge"]["separator"],
                cpu_threads=config["execution"]["cpu_threads"],
                weight_format=weight_format(config),
            )
            _worker_settings = key

        _worker_instance.on_measurement = on_measurement

        return _worker_instance


def close_worker_summarizer():
    global _worker_instance, _worker_settings
    with _worker_lock:
        if _worker_instance is not None:
            _worker_instance.close()

        _worker_instance, _worker_settings = None, None


def left_pad_requests(requests, pad_id):
    if not requests or any(not row for row in requests) or type(pad_id) is not int:
        raise ValueError("Nonempty requests and an explicit pad token are required")

    maximum = max(map(len, requests))

    return (
        [[pad_id] * (maximum - len(row)) + list(row) for row in requests],
        [[0] * (maximum - len(row)) + [1] * len(row) for row in requests],
    )
