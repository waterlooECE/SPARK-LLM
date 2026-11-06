"""Fixed-source recounting must preserve content while changing tokenizer identity."""

from copy import deepcopy
import unittest

from spark_llm_summarization.data.retokenization import retokenize_workloads
from spark_llm_summarization.data.workload_manifest import (
    text_hash,
    workload_statistics,
)
from spark_llm_summarization.models import Document


class CharacterTokenizer:
    model_name = "fixture/target"
    revision = "a" * 40

    def count_tokens(self, text):
        return len(text)


class RetokenizationTests(unittest.TestCase):
    def setUp(self):
        self.documents = [
            Document("first", "GAO", "First source", "First reference"),
            Document("second", "CRS", "Second source", "Second reference"),
            Document(
                "calibration", "GAO", "Calibration source", "Calibration reference"
            ),
        ]
        self.identity = dict(
            name=CharacterTokenizer.model_name,
            revision=CharacterTokenizer.revision,
            add_special_tokens=False,
            packages={},
        )
        self.parents = {
            "evaluation": self.manifest("natural", self.documents[:2]),
            "calibration": self.manifest("calibration", self.documents[2:]),
        }

    def manifest(self, profile, documents):
        records = [
            dict(
                document_id=document.document_id,
                source=document.source,
                source_token_count=len(document.text) + 3,
                text_sha256=text_hash(document.text),
                reference_sha256=text_hash(document.reference_summary),
            )
            for document in documents
        ]
        selection = dict(calibration_document_count=1, evaluation_document_count=2)
        if profile == "natural":
            selection.update(
                method="uniform_without_replacement",
                seed=42,
                eligible_document_count=3,
                excluded_empty_reports=0,
                excluded_duplicate_texts=0,
                excluded_calibration_reports=1,
                calibration_text_hashes=[text_hash(self.documents[2].text)],
            )

        return dict(
            format_version=1,
            profile=profile,
            selection=selection,
            metadata=dict(tokenizer=dict(name="fixture/original", revision="b" * 40)),
            documents=records,
            statistics=workload_statistics(records),
            corpus_index_sha256="c" * 64,
        )

    def recount(self, documents=None, identity=None):
        return retokenize_workloads(
            self.parents,
            self.documents if documents is None else documents,
            CharacterTokenizer(),
            identity=self.identity if identity is None else identity,
        )

    def test_recounts_tokens_preserving_source_order_and_original_manifests(self):
        original = deepcopy(self.parents)
        result = self.recount(documents=reversed(self.documents))

        self.assertEqual(self.parents, original)
        for name, parent in self.parents.items():
            manifest = result[name]
            self.assertEqual(manifest["selection"], parent["selection"])
            self.assertEqual(manifest["metadata"]["tokenizer"], self.identity)
            self.assertNotIn("corpus_index_sha256", manifest)
            self.assertNotEqual(manifest["statistics"], parent["statistics"])
            for before, after in zip(
                parent["documents"], manifest["documents"], strict=True
            ):
                self.assertEqual(before["document_id"], after["document_id"])
                self.assertEqual(before["text_sha256"], after["text_sha256"])
                self.assertEqual(before["reference_sha256"], after["reference_sha256"])
                self.assertEqual(
                    before["source_token_count"] - 3, after["source_token_count"]
                )

    def test_changed_source_or_reference_is_rejected(self):
        original = self.documents[0]
        for text, reference in (
            ("Altered source", original.reference_summary),
            (original.text, "Altered reference"),
        ):
            with self.subTest(text=text, reference=reference):
                document = Document(
                    original.document_id, original.source, text, reference
                )
                with self.assertRaisesRegex(ValueError, "source or reference changed"):
                    self.recount([document, *self.documents[1:]])

    def test_missing_and_duplicate_selected_documents_are_rejected(self):
        with self.assertRaisesRegex(ValueError, "Missing selected"):
            self.recount(self.documents[1:])

        with self.assertRaisesRegex(ValueError, "Duplicate selected"):
            self.recount([*self.documents, self.documents[0]])

    def test_mislabelled_tokenizer_cannot_publish_rebound_metadata(self):
        with self.assertRaisesRegex(ValueError, "differs from the tokenizer"):
            self.recount(identity=dict(self.identity, name="fixture/wrong"))

    def test_overlap_with_calibration_is_rejected(self):
        self.parents["calibration"] = self.manifest("calibration", self.documents[:1])
        with self.assertRaisesRegex(ValueError, "same source content"):
            self.recount()

    def test_length_targeted_selections_need_separate_revalidation(self):
        self.parents["evaluation"]["profile"] = "high"
        with self.assertRaisesRegex(ValueError, "natural or calibration"):
            self.recount()
