from copy import deepcopy
from dataclasses import replace
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from spark_llm_summarization.data.govreport import (
    DEFAULT_DATASET_REVISION,
    document_from_raw,
    iter_govreport,
    iter_raw_files,
    resolve_raw_files,
)
from spark_llm_summarization.data.workloads import (
    build_corpus_index,
    build_workloads,
    document_metadata,
    text_hash,
    verify_workloads,
    workload_statistics,
)
from spark_llm_summarization.models import Document
from spark_llm_summarization.data.tokenization import (
    DEFAULT_MODEL_REVISION,
    QwenTokenizer,
)


ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests/fixtures/govreport"


class CharacterTokenizer:
    def count_tokens(self, text):
        return len(text)


def fixture_paths():
    return {
        source: FIXTURES / f"{source.lower()}_train.jsonl" for source in ("GAO", "CRS")
    }


class GovReportTests(unittest.TestCase):
    def test_canonical_plain_text_and_source_ids(self):
        gao, crs = list(iter_raw_files(fixture_paths()))
        self.assertEqual(gao.document_id, "GAO_fixture-gao")
        self.assertEqual(gao.source, "GAO")
        self.assertEqual(
            gao.text, "Main findings First finding. Second finding. Appendix"
        )
        self.assertEqual(gao.reference_summary, "Findings summary.")
        self.assertEqual(crs.document_id, "CRS_fixture-crs")
        self.assertEqual(
            crs.text, "Letter Keep this letter. Café study Unicode: 中文 and résumé."
        )
        self.assertEqual(crs.reference_summary, "First summary. Second summary.")

    def test_download_resolution_is_commit_pinned_and_offline_by_default(self):
        download = Mock(
            side_effect=lambda **kw: str(FIXTURES / kw["filename"].split("/")[-1])
        )

        with patch.dict(
            sys.modules, {"huggingface_hub": SimpleNamespace(hf_hub_download=download)}
        ):
            documents = list(iter_govreport())

        self.assertEqual(len(documents), 2)

        for call in download.call_args_list:
            self.assertEqual(call.kwargs["revision"], DEFAULT_DATASET_REVISION)
            self.assertTrue(call.kwargs["local_files_only"])

        for revision in ("main", "", "bad"):
            with self.assertRaises(ValueError):
                resolve_raw_files(revision=revision)

        with self.assertRaises(ValueError):
            list(iter_govreport(config_name="structure"))

        with self.assertRaises(ValueError):
            resolve_raw_files(split="missing")

    def test_duplicate_or_malformed_raw_records_fail(self):
        with tempfile.TemporaryDirectory() as directory:
            paths = fixture_paths()
            gao = Path(directory) / "gao.jsonl"
            paths["GAO"] = gao
            record = (FIXTURES / "gao_train.jsonl").read_text()
            gao.write_text(record + "\n" + record)
            with self.assertRaisesRegex(ValueError, "Duplicate document ID"):
                list(iter_raw_files(paths))
            gao.write_text('{"id":"incomplete"}\n')
            with self.assertRaisesRegex(ValueError, "line 1"):
                list(iter_raw_files(paths))


class TokenizationTests(unittest.TestCase):
    def test_lazy_pinned_tokenizer_reused_without_source_truncation(self):
        backend = Mock()
        backend.encode.side_effect = lambda text, **kw: [ord(c) for c in text]
        factory = Mock(return_value=backend)

        with patch.dict(
            sys.modules,
            {
                "transformers": SimpleNamespace(
                    AutoTokenizer=SimpleNamespace(from_pretrained=factory)
                )
            },
        ):
            tokenizer = QwenTokenizer()
            factory.assert_not_called()
            text = "中文 résumé\n" * 1000
            document = Document("GAO_test", "GAO", text, "reference")
            tokenized = tokenizer.tokenize_document(document)
            self.assertEqual(tokenized.document_id, document.document_id)
            self.assertEqual("".join(map(chr, tokenized.token_ids)), text)
            self.assertEqual(tokenizer.count_tokens("abc"), 3)
            factory.assert_called_once()
            self.assertEqual(
                factory.call_args.kwargs["revision"], DEFAULT_MODEL_REVISION
            )
            self.assertTrue(factory.call_args.kwargs["local_files_only"])
            for call in backend.encode.call_args_list:
                self.assertFalse(call.kwargs["add_special_tokens"])
                self.assertFalse(call.kwargs["truncation"])

        with self.assertRaises(TypeError):
            QwenTokenizer().tokenize_text(None)


class WorkloadSelectionTests(unittest.TestCase):
    def setUp(self):
        records = [
            {
                "document_id": f"{source}_{i:04d}",
                "source": source,
                "source_token_count": i * i + 100,
                "text_sha256": text_hash(f"{source}-text-{i}"),
                "reference_sha256": text_hash(f"{source}-summary-{i}"),
            }
            for source in ("GAO", "CRS")
            for i in range(1, 251)
        ]
        self.index = {
            "format_version": 1,
            "metadata": {"fixture": True},
            "records": records,
        }

    def test_matched_sets_are_seeded_and_have_distinct_variability(self):
        first = build_workloads(self.index, document_count=24, calibration_count=8)
        shuffled = deepcopy(self.index)
        shuffled["records"].reverse()
        self.assertEqual(
            first, build_workloads(shuffled, document_count=24, calibration_count=8)
        )
        calibration = {r["text_sha256"] for r in first["calibration"]["documents"]}
        evaluation = [first[name] for name in ("low", "moderate", "high")]

        for manifest in evaluation:
            self.assertEqual(
                manifest["statistics"]["source_counts"], {"CRS": 12, "GAO": 12}
            )
            self.assertEqual(len(manifest["documents"]), 24)
            self.assertFalse(
                calibration & {r["text_sha256"] for r in manifest["documents"]}
            )

        totals = [m["statistics"]["total_source_tokens"] for m in evaluation]
        self.assertLessEqual(max(totals) / min(totals) - 1, 0.02)
        cvs = [m["statistics"]["length_cv"] for m in evaluation]
        self.assertLess(cvs[0], cvs[1])
        self.assertLess(cvs[1], cvs[2])
        self.assertNotEqual(
            first["calibration"]["documents"],
            build_workloads(self.index, document_count=24, seed=43)["calibration"][
                "documents"
            ],
        )

    def test_content_duplicates_and_empty_reports_are_accounted_for(self):
        duplicate = {**self.index["records"][0], "document_id": "GAO_duplicate"}
        empty = {
            **duplicate,
            "document_id": "GAO_empty",
            "source_token_count": 0,
            "text_sha256": text_hash(""),
        }
        self.index["records"].extend([duplicate, empty])
        result = build_workloads(self.index, document_count=24)

        for manifest in result.values():
            self.assertEqual(manifest["selection"]["excluded_duplicate_texts"], 1)
            self.assertEqual(manifest["selection"]["excluded_empty_reports"], 1)
            self.assertEqual(
                len({r["text_sha256"] for r in manifest["documents"]}),
                len(manifest["documents"]),
            )

    def test_impossible_or_invalid_selection_fails_explicitly(self):
        cases = [
            {"document_count": 1},
            {"document_count": 500},
            {"calibration_count": 0},
            {"gao_count": 99, "document_count": 24},
            {"target_mean": 10000000},
            {"target_cvs": (0.5, 0.1, 1)},
            {"token_tolerance": 0},
            {"target_mean": float("nan")},
        ]
        for case in cases:
            with self.subTest(case=case), self.assertRaises(ValueError):
                build_workloads(self.index, **case)


class ManifestReplayTests(unittest.TestCase):
    def setUp(self):
        self.docs = list(iter_raw_files(fixture_paths()))
        self.tokenizer = CharacterTokenizer()
        self.index = build_corpus_index(
            self.docs, self.tokenizer, metadata={"fixture": True}
        )
        rows = self.index["records"]
        self.manifest = {
            "format_version": 1,
            "profile": "low",
            "documents": rows,
            "selection": {
                "evaluation_document_count": 2,
                "source_quotas": {"GAO": 1, "CRS": 1},
            },
            "statistics": workload_statistics(rows),
        }

    def test_replay_preserves_manifest_order_and_all_content(self):
        result = verify_workloads(
            {"low": self.manifest}, reversed(self.docs), self.tokenizer
        )
        self.assertEqual(result["low"], self.docs)

    def test_replay_rejects_missing_duplicate_or_modified_inputs(self):
        cases = [
            self.docs[:1],
            self.docs + [self.docs[0]],
            [replace(self.docs[0], text="Changed"), self.docs[1]],
            [replace(self.docs[0], reference_summary="Changed"), self.docs[1]],
        ]
        for documents in cases:
            with self.subTest(documents=documents), self.assertRaises(ValueError):
                verify_workloads({"low": self.manifest}, documents, self.tokenizer)

    def test_replay_rejects_inconsistent_counts_and_statistics(self):
        for key in ("statistics", "selection"):
            manifest = deepcopy(self.manifest)
            if key == "statistics":
                manifest[key]["total_source_tokens"] += 1
            else:
                manifest[key]["evaluation_document_count"] += 1
            with self.assertRaises(ValueError):
                verify_workloads({"low": manifest}, self.docs, self.tokenizer)
        manifest = deepcopy(self.manifest)
        manifest["documents"] = []
        manifest["statistics"] = workload_statistics([])
        with self.assertRaises(ValueError):
            verify_workloads({"low": manifest}, self.docs, self.tokenizer)

    def test_replay_recounts_tokens_instead_of_trusting_the_index(self):
        manifest = deepcopy(self.manifest)
        manifest["documents"][0]["source_token_count"] += 1
        manifest["statistics"] = workload_statistics(manifest["documents"])
        with self.assertRaisesRegex(ValueError, "token count changed"):
            verify_workloads({"low": manifest}, self.docs, self.tokenizer)

    def test_calibration_cannot_share_evaluation_content(self):
        calibration = deepcopy(self.manifest)
        calibration["profile"] = "calibration"
        calibration["selection"]["calibration_document_count"] = 2
        with self.assertRaisesRegex(ValueError, "same source content"):
            verify_workloads(
                {"low": self.manifest, "calibration": calibration},
                self.docs,
                self.tokenizer,
            )


if __name__ == "__main__":
    unittest.main()
