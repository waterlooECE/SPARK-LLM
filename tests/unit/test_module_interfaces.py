import unittest

from spark_llm_summarization.chunking import chunk_document
from spark_llm_summarization.data.govreport import load_govreport
from spark_llm_summarization.inference import QwenSummarizer
from spark_llm_summarization.merge import merge_chunk_summaries
from spark_llm_summarization.partitioning import (
    assign_equal_count,
    assign_token_balanced,
)
from spark_llm_summarization.pipeline import run_pipeline
from spark_llm_summarization.tokenization import QwenTokenizer


class ModuleInterfaceTests(unittest.TestCase):
    def test_public_interfaces_are_importable(self) -> None:
        self.assertTrue(callable(load_govreport))
        self.assertTrue(callable(chunk_document))
        self.assertTrue(callable(assign_equal_count))
        self.assertTrue(callable(assign_token_balanced))
        self.assertTrue(callable(merge_chunk_summaries))
        self.assertTrue(callable(run_pipeline))
        self.assertTrue(callable(QwenTokenizer))
        self.assertTrue(callable(QwenSummarizer))


if __name__ == "__main__":
    unittest.main()
