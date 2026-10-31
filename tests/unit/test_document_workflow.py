from copy import deepcopy
from dataclasses import replace
from pathlib import Path
import unittest

from spark_llm_summarization.summarization.chunking import chunk_document
from spark_llm_summarization.config import load_config
from spark_llm_summarization.summarization.inference import (
    close_worker_summarizer,
    generated_payload,
    get_worker_summarizer,
)
from spark_llm_summarization.summarization.merge import (
    build_merge_plan,
    merge_chunk_summaries,
)
from spark_llm_summarization.models import (
    ChunkSummary,
    SummaryPayload,
    TokenizedDocument,
)
from spark_llm_summarization.summarization.prompting import (
    ContextBudgetError,
    RequestFormatter,
)
from spark_llm_summarization.summarization.workflow import summarize_document


class CharacterTokenizer:
    chat_template = "unit-test-template"

    def __len__(self):
        return 0x110000

    def encode(self, text, **kwargs):
        return list(map(ord, text))

    def apply_chat_template(self, messages, **kwargs):
        return "[user]" + messages[0]["content"] + "[assistant]"


class FakeSummarizer:
    merge_fan_in = 2
    max_new_tokens = 256

    def __init__(self, output_length=1):
        self.calls = []
        self.output_length = output_length

    def summarize_chunk(self, chunk):
        self.calls.append(("chunk", chunk.chunk_id))

        return ChunkSummary(
            chunk.document_id,
            chunk.chunk_id,
            str(chunk.chunk_id),
            (20,) * self.output_length,
        )

    def summarize_merge(self, payloads):
        self.calls.append(("merge", tuple(p.summary for p in payloads)))

        return SummaryPayload(
            "|".join(p.summary for p in payloads), (30,) * self.output_length
        )


class ChunkingTests(unittest.TestCase):
    def test_fixed_boundaries_cover_every_source_token_once(self):
        for length in (0, 1, 2047, 2048, 2049, 4096, 340773):
            with self.subTest(length=length):
                document = TokenizedDocument("source", tuple(range(length)))
                chunks = chunk_document(document)

                self.assertEqual(
                    tuple(t for c in chunks for t in c.token_ids), document.token_ids
                )
                self.assertEqual([c.chunk_id for c in chunks], list(range(len(chunks))))
                self.assertTrue(all(c.document_id == "source" for c in chunks))
                self.assertTrue(all(c.token_count == 2048 for c in chunks[:-1]))
                self.assertTrue(not chunks or 0 < chunks[-1].token_count <= 2048)
                self.assertEqual(chunks, chunk_document(document))

    def test_invalid_chunk_controls_fail(self):
        for size in (0, -1, True, 1.5):
            with self.assertRaises(ValueError):
                chunk_document(TokenizedDocument("id", (1, 2)), max_source_tokens=size)

        with self.assertRaises(ValueError):
            chunk_document(TokenizedDocument("id", (-1,)))


class MergeTests(unittest.TestCase):
    def test_graph_reaches_every_leaf_once_in_order(self):
        for count in (1, 2, 3, 5, 124, 125, 167):
            for fan_in in (2, 124):
                with self.subTest(count=count, fan_in=fan_in):
                    plan = build_merge_plan("doc", count, fan_in=fan_in)
                    leaves = {f"chunk:{i}": [i] for i in range(count)}
                    for node in plan.nodes:
                        self.assertTrue(2 <= len(node.predecessor_ids) <= fan_in)
                        leaves[node.node_id] = [
                            i for p in node.predecessor_ids for i in leaves[p]
                        ]

                    self.assertEqual(leaves[plan.final_node_id], list(range(count)))
                    self.assertEqual(
                        plan, build_merge_plan("doc", count, fan_in=fan_in)
                    )

    def test_singleton_carry_and_recursive_call_counts(self):
        self.assertEqual(len(build_merge_plan("doc", 1, fan_in=124).nodes), 0)
        self.assertEqual(len(build_merge_plan("doc", 124, fan_in=124).nodes), 1)
        self.assertEqual(len(build_merge_plan("doc", 125, fan_in=124).nodes), 2)
        self.assertEqual(len(build_merge_plan("doc", 167, fan_in=124).nodes), 3)

    def test_merge_order_and_topology_do_not_depend_on_output_length(self):
        plan = build_merge_plan("doc", 5, fan_in=2)
        for length in (1, 256):
            summarizer = FakeSummarizer(length)
            summaries = [
                ChunkSummary("doc", i, str(i), (20,) * length) for i in (4, 2, 0, 3, 1)
            ]
            result = merge_chunk_summaries(summaries, summarizer=summarizer, plan=plan)

            self.assertEqual(result.summary, "0|1|2|3|4")
            self.assertEqual(len(summarizer.calls), len(plan.nodes))

    def test_missing_duplicate_mixed_or_unbounded_results_fail_before_merge(self):
        rows = [ChunkSummary("doc", i, str(i), (20,)) for i in range(3)]
        cases = [
            rows[:2],
            [rows[0], rows[0], rows[2]],
            [replace(rows[0], document_id="other"), *rows[1:]],
            [replace(rows[0], token_ids=None), *rows[1:]],
            [replace(rows[0], token_ids=(20,) * 257), *rows[1:]],
            [replace(rows[0], summary=" "), *rows[1:]],
        ]
        plan = build_merge_plan("doc", 3, fan_in=2)

        for summaries in cases:
            summarizer = FakeSummarizer()
            with self.subTest(summaries=summaries), self.assertRaises(ValueError):
                merge_chunk_summaries(summaries, summarizer=summarizer, plan=plan)

            self.assertEqual(summarizer.calls, [])

    def test_rejects_changed_topology_or_output_budget(self):
        plan = build_merge_plan("doc", 3, fan_in=2)
        invalid = replace(plan, nodes=plan.nodes[:-1])
        for candidate in (invalid, replace(plan, max_summary_tokens=255)):
            with self.assertRaises(ValueError):
                merge_chunk_summaries([], summarizer=FakeSummarizer(), plan=candidate)


class RequestTests(unittest.TestCase):
    def formatter(self, **kwargs):
        return RequestFormatter(
            CharacterTokenizer(),
            chunk_prompt="c",
            merge_prompt="m",
            context_window=128,
            max_new_tokens=4,
            max_chunk_source_tokens=8,
            max_merge_source_tokens=20,
            **kwargs,
        )

    def test_content_tokens_are_spliced_without_decode_or_retokenization(self):
        formatter = self.formatter()
        source = (30000, 128578, 42)
        request = formatter.format_tokens(source, stage="chunk")
        prefix, suffix = formatter.wrappers["chunk"]

        self.assertEqual(request, prefix + source + suffix)

    def test_worst_case_merge_fan_in_and_context_admission(self):
        formatter = self.formatter()

        self.assertEqual(formatter.merge_fan_in, 3)
        payload = SummaryPayload("content", (40, 41, 42, 43))
        joined = formatter.join_summaries([payload] * formatter.merge_fan_in)

        self.assertEqual(len(joined), 16)
        self.assertLessEqual(
            len(formatter.format_tokens(joined, stage="merge")) + 4, 128
        )

        with self.assertRaises(ContextBudgetError):
            formatter.join_summaries([payload] * 4)

        with self.assertRaises(ContextBudgetError):
            formatter.format_tokens((40,) * 9, stage="chunk")

        with self.assertRaises(ContextBudgetError):
            RequestFormatter(
                CharacterTokenizer(),
                chunk_prompt="c",
                merge_prompt="m",
                context_window=20,
                max_new_tokens=4,
                max_chunk_source_tokens=8,
                max_merge_source_tokens=20,
            )

    def test_generation_accounting_stops_at_first_eos(self):
        payload, count, eos, cap = generated_payload(
            [20, 21, 9, 0], eos_ids=(9,), special_ids={0, 9}, max_new_tokens=4
        )

        self.assertEqual((payload, count, eos, cap), ((20, 21), 3, True, False))
        self.assertEqual(
            generated_payload(
                [20] * 4, eos_ids=(9,), special_ids={9}, max_new_tokens=4
            ),
            ((20,) * 4, 4, False, True),
        )


class WorkflowTests(unittest.TestCase):
    def test_complete_workflow_has_all_chunks_merges_and_one_final_summary(self):
        document = TokenizedDocument("doc", tuple(range(9)))
        summarizer = FakeSummarizer()
        execution = summarize_document(document, summarizer, max_source_tokens=2)

        self.assertEqual(execution.summary.summary, "0|1|2|3|4")
        self.assertEqual(execution.summary.document_id, "doc")
        self.assertEqual(len(summarizer.calls), 5 + len(execution.plan.nodes))

    def test_invalid_source_plan_fails_before_generation(self):
        document = TokenizedDocument("doc", (1, 2, 3))
        summarizer = FakeSummarizer()

        with self.assertRaises(ValueError):
            summarize_document(
                document,
                summarizer,
                max_source_tokens=2,
                plan=build_merge_plan("other", 2, fan_in=2),
            )

        with self.assertRaises(ValueError):
            summarize_document(TokenizedDocument("doc", ()), summarizer)

        self.assertEqual(summarizer.calls, [])

    def test_process_factory_reuses_instance_and_rejects_setting_changes(self):
        close_worker_summarizer()
        try:
            config = load_config(
                Path(__file__).resolve().parents[2] / "configs/default.toml"
            )
            first = get_worker_summarizer(config)

            self.assertIs(first, get_worker_summarizer(config))
            self.assertEqual(first.model_load_count, 0)
            changed = deepcopy(config)
            changed["prompts"]["merge"] = "changed"

            with self.assertRaises(RuntimeError):
                get_worker_summarizer(changed)
        finally:
            close_worker_summarizer()


if __name__ == "__main__":
    unittest.main()
