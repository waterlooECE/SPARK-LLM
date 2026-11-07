"""Check source-only batch fill without treating it as GPU performance evidence."""

from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from spark_llm_summarization.artifacts import file_sha256, read_json
from spark_llm_summarization.experiments.batch_supply import (
    prepared_batch_supply,
    summarize_supply,
)
from spark_llm_summarization.summarization.merge import build_merge_plan
from tests.fixtures.campaigns import CampaignFixture


class BatchSupplyTests(unittest.TestCase):
    def test_wider_batches_preserve_work_and_stay_within_document_windows(self):
        partitions = {
            0: [build_merge_plan(f"d{i}", 2, fan_in=124) for i in range(4)],
            1: [build_merge_plan("other", 3, fan_in=124)],
            2: [],
        }

        narrow, wide = summarize_supply(partitions, widths=[4, 32], admission=2)

        for summary in (narrow, wide):
            self.assertEqual(summary["chunk_calls"], 11)
            self.assertEqual(summary["merge_calls"], 5)
            self.assertEqual(summary["chunk_batches"], 3)
            self.assertEqual(summary["realized_chunk_widths"], {3: 1, 4: 2})
            self.assertEqual(summary["partitions"][-1]["chunk_batches"], 0)

        self.assertAlmostEqual(narrow["full_chunk_batch_fraction"], 2 / 3)
        self.assertEqual(wide["full_chunk_batch_fraction"], 0)
        self.assertAlmostEqual(wide["occupied_row_fraction"], 11 / (3 * 32))

    def test_single_chunk_completion_and_recursive_merges_keep_exact_coverage(self):
        partitions = {
            0: [
                build_merge_plan("one", 1, fan_in=2),
                build_merge_plan("recursive", 9, fan_in=2),
                build_merge_plan("last", 1, fan_in=2),
            ]
        }

        summaries = summarize_supply(partitions, widths=[1, 4, 16, 24, 32], admission=2)

        for summary in summaries:
            self.assertEqual(summary["chunk_calls"], 11)
            self.assertEqual(summary["merge_calls"], 8)

        self.assertEqual(summaries[-1]["realized_chunk_widths"], {1: 1, 10: 1})

    def test_invalid_widths_fail(self):
        for widths in ([], [True], [1, 2.0], [0], [4, 4], [4, 1]):
            with self.subTest(widths=widths), self.assertRaises(ValueError):
                summarize_supply({}, widths=widths, admission=2)

        with self.assertRaisesRegex(ValueError, "Admission"):
            summarize_supply({}, widths=[24], admission=0)


class PreparedSupplyTests(CampaignFixture, unittest.TestCase):
    def test_frozen_inputs_are_verified_and_never_modified(self):
        directory, plan = self.freeze(purpose="benchmark")
        condition = plan["conditions"][0]
        identity = read_json(directory / condition["manifest"])["metadata"]["tokenizer"]
        before = {
            str(path): file_sha256(path)
            for path in directory.rglob("*")
            if path.is_file()
        }

        with (
            patch(
                "spark_llm_summarization.experiments.batch_supply.tokenizer_identity",
                return_value=identity,
            ),
            patch("spark_llm_summarization.experiments.batch_supply.QwenTokenizer"),
            patch(
                "spark_llm_summarization.experiments.batch_supply.formatter_from_config",
                return_value=SimpleNamespace(merge_fan_in=124),
            ),
        ):
            result = prepared_batch_supply(
                directory,
                condition_id=condition["id"],
                widths=[1, 24, 32],
                cache_dir=Path("unused"),
            )

        self.assertEqual(result["documents"], 2)
        self.assertEqual(result["source_tokens"], 12)
        self.assertEqual(result["admission"], 2)
        self.assertEqual(result["widths"][-1]["chunk_calls"], 2)
        self.assertEqual(result["widths"][-1]["chunk_batches"], 2)
        self.assertIn("not GPU capacity", result["interpretation"])
        self.assertEqual(before, {name: file_sha256(name) for name in before})

        with self.assertRaisesRegex(ValueError, "Unknown frozen condition"):
            prepared_batch_supply(
                directory, condition_id="unknown", widths=[24], cache_dir=Path("unused")
            )

        with (directory / condition["assignments"]).open("a") as stream:
            stream.write(" ")

        with self.assertRaisesRegex(ValueError, "Frozen source/input changed"):
            prepared_batch_supply(
                directory,
                condition_id=condition["id"],
                widths=[24],
                cache_dir=Path("unused"),
            )
