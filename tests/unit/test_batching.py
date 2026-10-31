import tempfile
from pathlib import Path
import unittest
from spark_llm_summarization.summarization.batching import summarize_partition
from spark_llm_summarization.summarization.inference import (
    left_pad_requests,
    generated_payload,
)
from spark_llm_summarization.measurement.traces import (
    EventTrace,
    create_session,
    read_events,
    validate_call_traces,
)
from spark_llm_summarization.models import (
    ChunkSummary,
    SummaryPayload,
    TokenizedDocument,
)
from spark_llm_summarization.summarization.merge import build_merge_plan

from tests.fixtures.backends import BatchBackend


class BatchingTests(unittest.TestCase):
    def setUp(self):
        self.docs = (
            TokenizedDocument("a", (10,) * 5),
            TokenizedDocument("b", (11,) * 3),
        )
        self.plans = {
            d.document_id: build_merge_plan(
                d.document_id, (d.token_count + 1) // 2, fan_in=2
            )
            for d in self.docs
        }

    def test_left_padding_preserves_exact_tokens_and_masks_eos_pad(self):
        ids, mask = left_pad_requests([(9, 8), (7,)], 9)
        self.assertEqual(ids, [[9, 8], [9, 7]])
        self.assertEqual(mask, [[1, 1], [0, 1]])
        self.assertEqual(
            generated_payload(
                [20, 99, 99, 99], eos_ids=[99], special_ids={99}, max_new_tokens=4
            ),
            ((20,), 2, True, False),
        )

    def test_widths_restore_ids_and_share_bounded_fifo_admission(self):
        for width in (1, 2, 4):
            backend = BatchBackend()
            result = summarize_partition(
                self.docs,
                backend,
                plans=self.plans,
                width=width,
                admission=2,
                max_source_tokens=2,
            )
            self.assertEqual([r.summary.document_id for r in result], ["a", "b"])
            self.assertEqual(
                [x for batch in backend.batches for x in batch],
                [("a", 0), ("a", 1), ("a", 2), ("b", 0), ("b", 1)],
            )
            self.assertTrue(all(len(b) <= width for b in backend.batches))

        backend = BatchBackend()
        summarize_partition(
            self.docs,
            backend,
            plans=self.plans,
            width=4,
            admission=1,
            max_source_tokens=2,
        )
        self.assertTrue(
            all(len({doc for doc, _ in batch}) == 1 for batch in backend.batches)
        )

    def test_cross_document_batch_traces_cover_graph_and_actual_width(self):
        with tempfile.TemporaryDirectory() as tmp:
            session = create_session(Path(tmp), sample_interval_seconds=1.0)
            trace = EventTrace(
                session,
                scope="document",
                task=dict(attempt_number=0, task_attempt_id=1),
            )
            summarize_partition(
                self.docs,
                BatchBackend(),
                plans=self.plans,
                width=2,
                admission=2,
                max_source_tokens=2,
                trace=trace,
            )
            calls = validate_call_traces(
                read_events(session),
                self.plans,
                source_token_counts={"a": 5, "b": 3},
                chunk_source_tokens=2,
            )
            self.assertEqual(len(calls), 8)
            self.assertEqual(
                calls["a/chunk:2"]["batch_id"], calls["b/chunk:0"]["batch_id"]
            )
            self.assertEqual(calls["a/chunk:2"]["statistics"]["padding_tokens"], 1)

    def test_oom_is_retained_without_reducing_width_or_retrying(self):
        with tempfile.TemporaryDirectory() as tmp:
            session = create_session(Path(tmp), sample_interval_seconds=1.0)
            trace = EventTrace(
                session,
                scope="document",
                task=dict(attempt_number=0, task_attempt_id=1),
            )
            backend = BatchBackend()
            backend.fail = True
            with self.assertRaisesRegex(RuntimeError, "OOM"):
                summarize_partition(
                    self.docs,
                    backend,
                    plans=self.plans,
                    width=2,
                    admission=2,
                    max_source_tokens=2,
                    trace=trace,
                )
            self.assertEqual(len(backend.batches), 1)
            self.assertEqual(
                sum(e["event"] == "call_failed" for e in read_events(session)), 2
            )
