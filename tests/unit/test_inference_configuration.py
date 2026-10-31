from pathlib import Path
import tomllib
import unittest

from spark_llm_summarization.summarization.inference import (
    DEFAULT_CHUNK_PROMPT,
    DEFAULT_MERGE_PROMPT,
    QwenSummarizer,
)
from spark_llm_summarization.summarization.merge import DEFAULT_MAX_SOURCE_TOKENS


class InferenceConfigurationTests(unittest.TestCase):
    def test_default_configuration_matches_public_defaults(self):
        root = Path(__file__).resolve().parents[2]
        config = tomllib.loads((root / "configs/default.toml").read_text())

        self.assertEqual(config["prompts"]["chunk"], DEFAULT_CHUNK_PROMPT)
        self.assertEqual(config["prompts"]["merge"], DEFAULT_MERGE_PROMPT)
        self.assertEqual(
            config["merge"]["max_source_tokens"], DEFAULT_MAX_SOURCE_TOKENS
        )

    def test_custom_prompts_and_callback_do_not_load_model(self):
        measurements = []
        summarizer = QwenSummarizer(
            chunk_prompt="Chunk instruction",
            merge_prompt="Merge instruction",
            on_measurement=measurements.append,
        )

        self.assertEqual(summarizer.chunk_prompt, "Chunk instruction")
        self.assertEqual(summarizer.merge_prompt, "Merge instruction")
        self.assertEqual(summarizer.on_measurement, measurements.append)
        self.assertIsNone(summarizer.model_load_seconds)
        self.assertEqual(measurements, [])
