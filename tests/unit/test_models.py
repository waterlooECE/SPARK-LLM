import unittest
from dataclasses import FrozenInstanceError

from spark_llm_summarization.models import (
    Chunk,
    ChunkSummary,
    Document,
    DocumentSummary,
    PartitionAssignment,
    TokenizedDocument,
)


class ModelContractTests(unittest.TestCase):
    def test_document_fields(self) -> None:
        document = Document(
            document_id="doc-1",
            source="GAO",
            text="source text",
            reference_summary="reference",
        )

        self.assertEqual(document.document_id, "doc-1")
        self.assertEqual(document.source, "GAO")

    def test_token_count_is_derived_from_tokens(self) -> None:
        tokenized = TokenizedDocument(
            document_id="doc-1",
            token_ids=(10, 20, 30),
        )

        self.assertEqual(tokenized.token_count, 3)

    def test_chunk_identity_and_count(self) -> None:
        chunk = Chunk(
            document_id="doc-1",
            chunk_id=2,
            token_ids=(1, 2, 3, 4),
        )

        self.assertEqual(chunk.document_id, "doc-1")
        self.assertEqual(chunk.chunk_id, 2)
        self.assertEqual(chunk.token_count, 4)

    def test_partition_assignment(self) -> None:
        assignment = PartitionAssignment(
            document_id="doc-1",
            partition_id=1,
            source_token_count=4096,
        )

        self.assertEqual(assignment.partition_id, 1)
        self.assertEqual(assignment.source_token_count, 4096)

    def test_summary_records_preserve_identity(self) -> None:
        chunk_summary = ChunkSummary(
            document_id="doc-1",
            chunk_id=0,
            summary="chunk summary",
        )
        document_summary = DocumentSummary(
            document_id="doc-1",
            summary="document summary",
        )

        self.assertEqual(chunk_summary.document_id, document_summary.document_id)

    def test_records_are_immutable(self) -> None:
        document = Document(
            document_id="doc-1",
            source="CRS",
            text="source text",
            reference_summary="reference",
        )

        with self.assertRaises(FrozenInstanceError):
            document.text = "changed"  # type: ignore[misc]


if __name__ == "__main__":
    unittest.main()
