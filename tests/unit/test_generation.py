from contextlib import nullcontext
from copy import deepcopy
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from spark_llm_summarization.models import Chunk, SummaryPayload, TokenizedDocument
from spark_llm_summarization.measurement.traces import (
    EventTrace,
    create_session,
    read_events,
    validate_call_traces,
)
from spark_llm_summarization.summarization.batching import summarize_partition
from spark_llm_summarization.summarization.merge import build_merge_plan
from spark_llm_summarization.summarization.inference import QwenSummarizer


class GenerationTests(unittest.TestCase):
    def setUp(self):
        self.measurements = []
        self.events = []
        self.summarizer = QwenSummarizer(
            max_new_tokens=3, on_measurement=self.measurements.append
        )
        self.summarizer.on_event = lambda event, fields: self.events.append(
            (event, fields)
        )
        tokenizer = SimpleNamespace(
            pad_token_id=99,
            eos_token_id=99,
            all_special_ids=[98, 99],
            decode=lambda tokens, **kwargs: " ".join(map(str, tokens)),
        )
        self.summarizer._formatter = SimpleNamespace(
            tokenizer=tokenizer,
            separator_ids=(7,),
            merge_fan_in=2,
            format_tokens=lambda tokens, *, stage: [1, *tokens, 2],
            join_summaries=lambda summaries: tuple(
                t for s in summaries for t in s.token_ids
            ),
        )
        self.model = Mock(generation_config=SimpleNamespace(eos_token_id=[98, 99]))
        self.summarizer._model = self.model
        self.generated = [[21, 99, 99], [22, 23, 24]]

        def generate(inputs, **kwargs):
            rows = [row + new for row, new in zip(inputs, self.generated)]

            class Output:
                def __getitem__(self, key):
                    index, span = key

                    return SimpleNamespace(tolist=lambda: rows[index][span])

            return Output()

        self.model.generate.side_effect = generate
        self.torch = Mock()
        self.torch.tensor.side_effect = lambda rows, **kwargs: rows
        self.torch.inference_mode.side_effect = nullcontext
        self.torch.cuda.max_memory_allocated.return_value = 100
        self.torch.cuda.max_memory_reserved.return_value = 200
        self.generation_config = Mock(side_effect=lambda **kwargs: kwargs)
        self.modules = patch.dict(
            "sys.modules",
            {
                "torch": self.torch,
                "transformers": SimpleNamespace(
                    GenerationConfig=self.generation_config
                ),
            },
        )
        self.modules.start()
        self.addCleanup(self.modules.stop)

    def test_batch_preserves_tokens_masks_eos_counts_and_one_generate_call(self):
        chunks = (Chunk("a", 0, (10, 11)), Chunk("b", 0, (12,)))
        summaries = self.summarizer.summarize_chunks(chunks)
        self.model.generate.assert_called_once()
        args, kwargs = self.model.generate.call_args

        self.assertEqual(args[0], [[1, 10, 11, 2], [99, 1, 12, 2]])
        self.assertEqual(kwargs["attention_mask"], [[1, 1, 1, 1], [0, 1, 1, 1]])
        self.assertEqual(kwargs["generation_config"]["min_new_tokens"], 0)
        self.assertEqual(
            [(s.document_id, s.chunk_id, s.token_ids) for s in summaries],
            [("a", 0, (21,)), ("b", 0, (22, 23, 24))],
        )
        self.assertEqual([m.input_tokens for m in self.measurements], [4, 3])
        self.assertEqual([m.generated_tokens for m in self.measurements], [2, 3])
        self.assertEqual([m.eos_reached for m in self.measurements], [True, False])
        self.assertEqual([m.hit_token_cap for m in self.measurements], [False, True])
        self.assertEqual(
            self.measurements[0].generation_seconds,
            self.measurements[1].generation_seconds,
        )
        available = [
            fields for event, fields in self.events if event == "output_available"
        ]

        self.assertEqual([row["eos_inactive_slots"] for row in available], [1, 0])
        self.assertEqual([row["row_index"] for row in available], [0, 1])

    def test_scalar_merge_has_width_one_and_unindexed_events(self):
        self.model.generation_config.eos_token_id = None
        result = self.summarizer.summarize_merge(
            [SummaryPayload("source summary", (10,))]
        )

        self.assertEqual(result, SummaryPayload("21", (21,)))
        args, kwargs = self.model.generate.call_args

        self.assertEqual(args[0], [[1, 10, 2]])
        self.assertEqual(kwargs["attention_mask"], [[1, 1, 1]])
        self.assertEqual(kwargs["generation_config"]["eos_token_id"], [99])
        self.assertEqual(self.measurements[0].stage, "merge")
        self.assertTrue(all("row_index" not in fields for _, fields in self.events))

    def test_mixed_eos_batch_trace_accepts_actual_inactive_slots_and_rejects_tampering(
        self,
    ):
        documents = (TokenizedDocument("a", (10, 11)), TokenizedDocument("b", (12,)))
        plans = {
            d.document_id: build_merge_plan(
                d.document_id, 1, fan_in=2, max_summary_tokens=3
            )
            for d in documents
        }

        with tempfile.TemporaryDirectory() as temporary:
            session = create_session(Path(temporary), sample_interval_seconds=1)
            trace = EventTrace(
                session,
                scope="document",
                task=dict(attempt_number=0, task_attempt_id=1),
            )
            summarize_partition(
                documents,
                self.summarizer,
                plans=plans,
                width=2,
                admission=2,
                max_source_tokens=2,
                trace=trace,
            )
            events = read_events(session)
            calls = validate_call_traces(
                events,
                plans,
                source_token_counts={"a": 2, "b": 1},
                chunk_source_tokens=2,
            )

            self.assertEqual(calls["a/chunk:0"]["statistics"]["eos_inactive_slots"], 1)
            self.assertEqual(calls["b/chunk:0"]["statistics"]["eos_inactive_slots"], 0)
            altered = deepcopy(events)
            available = next(
                e
                for e in altered
                if e["event"] == "output_available" and e["document_id"] == "a"
            )
            available["eos_inactive_slots"] = 0

            with self.assertRaisesRegex(
                ValueError, "statistics differ from raw events"
            ):
                validate_call_traces(
                    altered,
                    plans,
                    source_token_counts={"a": 2, "b": 1},
                    chunk_source_tokens=2,
                )

    def test_forced_cap_uses_same_generation_path_and_failure_is_not_retried(self):
        self.summarizer.summarize_chunks(
            [Chunk("a", 0, (10,))], force_output_limit=True
        )

        self.assertEqual(self.generation_config.call_args.kwargs["min_new_tokens"], 3)
        self.model.generate.reset_mock()
        self.model.generate.side_effect = RuntimeError("out of memory")
        self.measurements.clear()

        with self.assertRaisesRegex(RuntimeError, "out of memory"):
            self.summarizer.summarize_chunk(Chunk("a", 1, (11,)))

        self.model.generate.assert_called_once()

        self.assertEqual(self.measurements, [])


if __name__ == "__main__":
    unittest.main()
