"""Deterministic generation events for batching and execution checks."""

from spark_llm_summarization.models import ChunkSummary, SummaryPayload


class BatchBackend:
    merge_fan_in = 2
    max_new_tokens = 256
    on_event = None
    fail = False

    def __init__(self):
        self.batches = []

    def events(self, stage, size, *, index=None, width=1, padding=0):

        def emit(kind, **fields):
            if index is not None:
                fields["row_index"] = index

            if self.on_event:
                self.on_event(kind, fields)

        emit(
            "request_prepared",
            stage=stage,
            input_tokens=size + 5,
            payload_input_tokens=size,
            prompt_tokens=5,
            separator_tokens=1,
            batch_width=width,
            padding_tokens=padding,
        )
        emit("gpu_execution_started")
        emit(
            "gpu_execution_finished",
            generation_seconds=0.001,
            peak_allocated_bytes=100,
            peak_reserved_bytes=200,
        )
        emit(
            "output_available",
            generated_tokens=2,
            payload_tokens=1,
            eos_reached=True,
            hit_token_cap=False,
            eos_inactive_slots=0,
        )

    def summarize_chunks(self, chunks):
        self.batches.append(
            tuple((chunk.document_id, chunk.chunk_id) for chunk in chunks)
        )

        if self.fail:
            raise RuntimeError("simulated OOM")

        maximum = max(len(chunk.token_ids) for chunk in chunks)

        for index, chunk in enumerate(chunks):
            self.events(
                "chunk",
                len(chunk.token_ids),
                index=index,
                width=len(chunks),
                padding=maximum - len(chunk.token_ids),
            )

        return tuple(
            ChunkSummary(chunk.document_id, chunk.chunk_id, "s", (20,))
            for chunk in chunks
        )

    def summarize_chunk(self, chunk):
        self.events("chunk", len(chunk.token_ids))

        return ChunkSummary(chunk.document_id, chunk.chunk_id, "s", (20,))

    def summarize_merge(self, payloads):
        self.events("merge", len(payloads) * 2 - 1)

        return SummaryPayload("s", (20,))

    @property
    def formatter(self):
        return self

    def join_summaries(self, payloads):
        return (20,) * (len(payloads) * 2 - 1)

    def _generate_requests(self, requests, *, stage, indexed_events):
        lengths = [len(payload) for payload in requests]
        maximum = max(lengths)
        for index, size in enumerate(lengths):
            self.events(
                stage,
                size,
                index=index if indexed_events else None,
                width=len(lengths),
                padding=maximum - size,
            )

        return tuple(SummaryPayload("s", (20,)) for _ in requests)
