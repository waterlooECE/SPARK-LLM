import unittest

from tests.fixtures import (
    CHUNK_SUMMARIES,
    CHUNKS,
    DOCUMENTS,
    TOKENIZED_DOCUMENTS,
)


class FixtureTests(unittest.TestCase):
    def test_document_ids_match_tokenized_document_ids(self) -> None:
        self.assertEqual(
            {document.document_id for document in DOCUMENTS},
            {document.document_id for document in TOKENIZED_DOCUMENTS},
        )

    def test_chunks_reference_known_documents(self) -> None:
        known_ids = {document.document_id for document in TOKENIZED_DOCUMENTS}
        self.assertTrue(all(chunk.document_id in known_ids for chunk in CHUNKS))

    def test_chunk_summaries_reference_known_chunks(self) -> None:
        chunk_keys = {(chunk.document_id, chunk.chunk_id) for chunk in CHUNKS}
        summary_keys = {
            (summary.document_id, summary.chunk_id)
            for summary in CHUNK_SUMMARIES
        }
        self.assertTrue(summary_keys.issubset(chunk_keys))


if __name__ == "__main__":
    unittest.main()
