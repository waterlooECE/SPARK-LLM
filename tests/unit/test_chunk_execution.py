from dataclasses import replace
from pathlib import Path
import tempfile
import unittest

from spark_llm_summarization.execution.chunks import validate_independent_results
from spark_llm_summarization.execution.spark import PartitionExecution
from spark_llm_summarization.summarization.workflow import DocumentExecution
from spark_llm_summarization.models import DocumentSummary, InferenceMeasurement
from spark_llm_summarization.partitioning import assign_equal_count
from spark_llm_summarization.execution.chunks import chunk_layout, restore_summaries
from spark_llm_summarization.models import TokenizedDocument, ChunkSummary
from spark_llm_summarization.summarization.merge import (
    build_merge_plan,
    merge_chunk_summaries,
)
from spark_llm_summarization.summarization.batching import traced_chunks
from spark_llm_summarization.measurement.traces import (
    EventTrace,
    DocumentTrace,
    create_session,
    read_events,
    validate_call_traces,
)
from spark_llm_summarization.summarization.chunking import chunk_document
from tests.fixtures.backends import BatchBackend


class IndependentChunksTests(unittest.TestCase):
    def test_layout_distributes_unchanged_chunks_and_preserves_source_coverage(self):
        docs = (
            TokenizedDocument("long", tuple(range(9))),
            TokenizedDocument("short", (10, 11)),
        )
        config = {"execution": {"partitions": 3}, "chunking": {"max_source_tokens": 2}}
        layout = chunk_layout(docs, config)

        self.assertEqual([p for p, c in layout], [0, 1, 2, 0, 1, 2])

        for doc in docs:
            self.assertEqual(
                tuple(
                    t
                    for p, c in layout
                    if c.document_id == doc.document_id
                    for t in c.token_ids
                ),
                doc.token_ids,
            )

        self.assertEqual(len({p for p, c in layout if c.document_id == "long"}), 3)

    def test_regrouping_restores_order_and_rejects_missing_duplicate_mixed_outputs(
        self,
    ):
        rows = [ChunkSummary("a", i, str(i), (20,)) for i in range(3)]

        self.assertEqual(restore_summaries("a", rows[::-1], 3), tuple(rows))
        for bad in (
            rows[:2],
            [rows[0], rows[0], rows[2]],
            [replace(rows[0], document_id="b"), *rows[1:]],
        ):
            with self.assertRaises(ValueError):
                restore_summaries("a", bad, 3)

    def test_cross_host_merge_uses_receipts_and_missing_receipt_fails(self):
        for length in (2, 3):
            with self.subTest(source_tokens=length):
                self.check_receipts(length)

    def check_receipts(self, length):
        with tempfile.TemporaryDirectory() as tmp:
            session = create_session(Path(tmp), sample_interval_seconds=1.0)
            doc = TokenizedDocument("a", tuple(range(length)))
            plan = build_merge_plan("a", (length + 1) // 2, fan_in=2)
            backend = BatchBackend()
            summaries = []
            for i, chunk in enumerate(chunk_document(doc, max_source_tokens=2)):
                trace = EventTrace(
                    session,
                    scope="document",
                    task={"attempt_number": 0, "task_attempt_id": i},
                )
                trace.host = f"producer-{i}"
                fragment = DocumentTrace(trace, plan)
                fragment.ready = trace.emit("source_chunks_ready", document_id="a")
                summaries.extend(traced_chunks([chunk], [fragment], backend))

            trace = EventTrace(
                session,
                scope="document",
                task={"attempt_number": 0, "task_attempt_id": 3},
            )
            trace.host = "consumer"
            consumer = DocumentTrace(trace, plan)
            consumer.begin()
            for summary in summaries:
                node = f"chunk:{summary.chunk_id}"
                consumer.outputs[node] = trace.emit(
                    "predecessor_received",
                    document_id="a",
                    predecessor_call_id=f"a/{node}",
                )

            merge_chunk_summaries(
                summaries, summarizer=backend, plan=plan, trace=consumer
            )
            consumer.complete()
            events = read_events(session)

            for row in events:
                if row["host"].startswith("producer"):
                    for key in [
                        "monotonic_ns",
                        "dependency_ready_ns",
                        "queue_entry_ns",
                        "dispatch_ns",
                        "gpu_start_ns",
                        "gpu_end_ns",
                        "output_available_ns",
                    ]:
                        if key in row:
                            row[key] += 10**18

            calls = validate_call_traces(
                events,
                {"a": plan},
                source_token_counts={"a": length},
                chunk_source_tokens=2,
                distributed=True,
            )

            self.assertEqual(len(calls), plan.chunk_count + len(plan.nodes))
            with self.assertRaises(ValueError):
                validate_call_traces(
                    [e for e in events if e["event"] != "predecessor_received"],
                    {"a": plan},
                    distributed=True,
                )

            with self.assertRaises(ValueError):
                validate_call_traces(events, {"a": plan})

    def test_stage_validation_rejects_missing_work_and_model_reload(self):
        docs = (TokenizedDocument("a", (10, 11, 12)),)
        config = {"execution": {"partitions": 2}, "chunking": {"max_source_tokens": 2}}
        assignments = assign_equal_count(docs, partition_count=2, seed=42)
        plans = {"a": build_merge_plan("a", 2, fan_in=2)}
        identity = {"pid": 1, "gpu_uuid": "GPU-one", "model_load_count": 1}
        pool = {"replicas": [{"task": {"host": "worker"}, "model_identity": identity}]}
        chunk_rows = []
        merge_rows = []
        summaries = [ChunkSummary("a", i, "s", (20,)) for i in range(2)]
        destination = assignments[0].partition_id

        for p in range(2):
            task = {"partition_id": p, "host": "worker", "pid": 1, "attempt_number": 0}
            chunk_rows.append(
                PartitionExecution(
                    p,
                    task,
                    ("a",),
                    (),
                    identity,
                    (InferenceMeasurement("chunk", 2, 2, 0.1),),
                    1,
                    2,
                    "chunks",
                    chunk_summaries=(summaries[p],),
                )
            )
            execution = DocumentExecution(
                DocumentSummary("a", "s"), plans["a"], tuple(summaries)
            )
            merge_rows.append(
                PartitionExecution(
                    p,
                    task,
                    ("a",) if p == destination else (),
                    (execution,) if p == destination else (),
                    identity if p == destination else None,
                    (
                        (InferenceMeasurement("merge", 3, 2, 0.1),)
                        if p == destination
                        else ()
                    ),
                    3,
                    4,
                    "merges",
                )
            )

        def check(chunks, merges):
            validate_independent_results(
                chunks, merges, docs, assignments, plans, config, pool
            )

        check(chunk_rows, merge_rows)

        for bad in [
            chunk_rows[:1],
            [replace(chunk_rows[0], chunk_summaries=()), chunk_rows[1]],
            [replace(chunk_rows[0], executions=(summaries[0],)), chunk_rows[1]],
            [
                replace(chunk_rows[0], model_identity={**identity, "pid": 2}),
                chunk_rows[1],
            ],
        ]:
            with self.assertRaises(ValueError):
                check(bad, merge_rows)

        wrong_merges = list(merge_rows)
        wrong_merges[destination] = replace(
            merge_rows[destination], chunk_summaries=(summaries[0],)
        )

        with self.assertRaises(ValueError):
            check(chunk_rows, wrong_merges)
