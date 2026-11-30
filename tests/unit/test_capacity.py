from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from spark_llm_summarization.artifacts import read_json
from spark_llm_summarization.config import load_config
from spark_llm_summarization.experiments.capacity import (
    capacity_cases,
    probe,
    validate_capacity_widths,
)
from spark_llm_summarization.models import InferenceMeasurement


ROOT = Path(__file__).resolve().parents[2]


class CapacityFailureTests(unittest.TestCase):
    def test_extended_widths_require_an_ordered_prefix_and_padded_cases(self):
        validate_capacity_widths([1, 2, 4, 6, 8, 12, 15, 16, 24, 32])
        validate_capacity_widths([1, 2, 4, 6, 8, 12, 15, 16])
        validate_capacity_widths([1, 2, 4, 6, 8, 12, 15])
        validate_capacity_widths([1, 2, 4, 6, 8, 12])
        validate_capacity_widths([1, 2, 4, 6, 8])
        validate_capacity_widths([1, 2, 4, 6])
        config = load_config(ROOT / "configs/default.toml")
        config["chunking"]["max_source_tokens"] = 2000
        cases = dict(capacity_cases(config, [1, 2, 4, 6, 8, 12, 15, 16]))
        self.assertEqual(cases["chunk_batch"], (2000,) * 16)
        self.assertEqual(cases["padded_chunk_batch"], (2000,) + (1000,) * 15)
        self.assertEqual(cases["longest_merge"], (32000,))

        for widths in (
            [1, 8],
            [1, 16],
            [1, 2, 4, 6, 8, 16],
            [1, 2, 4, 6, 8, 12, 16],
            [1, 2, 6, 4],
            [1, 2, 4, 4],
            [True],
            [1, 2.0],
            [],
        ):
            with self.subTest(widths=widths), self.assertRaises(ValueError):
                validate_capacity_widths(widths)

    def test_retained_versions_keep_their_original_ladders(self):
        validate_capacity_widths([1, 2, 4], format_version=1)
        validate_capacity_widths([1, 2, 4, 6, 8, 16], format_version=2)
        validate_capacity_widths([1, 2, 4, 6, 8, 12, 16], format_version=3)
        validate_capacity_widths([1, 2, 4, 6, 8, 12, 15, 16], format_version=4)

        for version in (1, 2, 3, 4):
            with self.subTest(version=version), self.assertRaises(ValueError):
                validate_capacity_widths(
                    [1, 2, 4, 6, 8, 12, 15, 16, 24], format_version=version
                )

        for version in (1, 2):
            for widths in ([1, 2, 4, 6, 8, 12], [1, 2, 4, 6, 8, 12, 16]):
                with self.subTest(version=version, widths=widths):
                    with self.assertRaises(ValueError):
                        validate_capacity_widths(widths, format_version=version)

        with self.assertRaises(ValueError):
            validate_capacity_widths([1, 2, 4, 6], format_version=1)

        for version in (1, 2, 3):
            with self.subTest(version=version), self.assertRaises(ValueError):
                validate_capacity_widths(
                    [1, 2, 4, 6, 8, 12, 15], format_version=version
                )

    def test_width_twelve_has_full_padded_and_scalar_merge_cases(self):
        config = load_config(ROOT / "configs/default.toml")
        config["chunking"]["max_source_tokens"] = 2000

        cases = capacity_cases(config, [1, 2, 4, 6, 8, 12])
        width_twelve = {
            kind: lengths for kind, lengths in cases if len(lengths) == 12
        }

        self.assertEqual(width_twelve["chunk_batch"], (2000,) * 12)
        self.assertEqual(
            width_twelve["padded_chunk_batch"], (2000,) + (1000,) * 11
        )
        self.assertEqual(cases[-1], ("longest_merge", (32000,)))

    def test_wider_batches_have_full_and_padded_cases(self):
        config = load_config(ROOT / "configs/default.toml")

        cases = capacity_cases(config, [1, 2, 4, 6, 8, 12, 15, 16, 24, 32])
        for width in (15, 16, 24, 32):
            selected = {
                kind: lengths for kind, lengths in cases if len(lengths) == width
            }

            with self.subTest(width=width):
                self.assertEqual(selected["chunk_batch"], (2048,) * width)
                self.assertEqual(
                    selected["padded_chunk_batch"], (2048,) + (1024,) * (width - 1)
                )

        self.assertEqual(cases[-1], ("longest_merge", (32000,)))

    def test_merge_batch_capacity_covers_each_enabled_width(self):
        config = load_config(ROOT / "configs/nebula.toml")
        config["batching"]["merge_width"] = 6
        limit = config["merge"]["max_source_tokens"]

        cases = {
            (kind, len(lengths)): lengths
            for kind, lengths in capacity_cases(config, [1, 2, 4, 6, 8])
        }

        for width in (2, 4, 6):
            self.assertEqual(cases["longest_merge_batch", width], (limit,) * width)
            self.assertEqual(
                cases["padded_merge_batch", width],
                (limit,) + (limit // 2,) * (width - 1),
            )

        self.assertNotIn(("longest_merge_batch", 8), cases)
        with self.assertRaisesRegex(ValueError, "configured merge width"):
            capacity_cases(config, [1, 2, 4])

    def test_padded_failure_retains_shape_and_completed_uniform_cases(self):
        config = load_config(ROOT / "configs/default.toml")
        task = dict(host="worker", pid=1)
        formatter = Mock()
        formatter.encode.return_value = (7,)
        formatter.description.return_value = {}
        model = SimpleNamespace(
            formatter=formatter,
            max_new_tokens=256,
            identity=lambda: task,
            on_event=None,
            on_measurement=None,
        )

        def summarize(chunks, *, force_output_limit):
            self.assertTrue(force_output_limit)
            lengths = [len(chunk.token_ids) for chunk in chunks]

            if len(set(lengths)) > 1:
                model.on_event("request_prepared", dict(padding_tokens=1024))
                raise RuntimeError("padded allocation failed")

            for length in lengths:
                model.on_measurement(
                    InferenceMeasurement(
                        "chunk", length + 50, 256, 1.0, False, True, 256
                    )
                )

        def get_model(config, *, on_measurement):
            model.on_measurement = on_measurement
            return model

        model.summarize_chunks = summarize

        with TemporaryDirectory() as temporary:
            output = Path(temporary)
            (output / "workers").mkdir()
            with (
                patch(
                    "spark_llm_summarization.experiments.capacity.task_identity",
                    return_value=task,
                ),
                patch(
                    "spark_llm_summarization.summarization.inference.get_worker_summarizer",
                    side_effect=get_model,
                ),
                self.assertRaisesRegex(RuntimeError, "padded allocation failed"),
            ):
                list(
                    probe(
                        iter(()),
                        config=config,
                        widths=[1, 2],
                        replicas={"worker": task},
                        output=temporary,
                    )
                )

            retained = read_json(output / "workers/worker-1.json")

        self.assertFalse(retained["success"])
        self.assertEqual(retained["current_case"]["kind"], "padded_chunk_batch")
        self.assertEqual(
            retained["current_case"]["payload_source_tokens"], [2048, 1024]
        )
        self.assertEqual(len(retained["records"]), 2)
        self.assertEqual(retained["events"][0]["padding_tokens"], 1024)
        self.assertEqual(retained["error"], "padded allocation failed")
        self.assertIsNone(model.on_event)
        self.assertIsNone(model.on_measurement)


if __name__ == "__main__":
    unittest.main()
