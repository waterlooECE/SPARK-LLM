"""CPU preparation receipts preserve coverage without invoking distributed work."""

from copy import deepcopy
import importlib.util
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from pyspark.serializers import CloudPickleSerializer

from spark_llm_summarization.config import load_config
from spark_llm_summarization.data.workload_manifest import (
    text_hash,
    workload_statistics,
)
from spark_llm_summarization.experiments.preparation_preflight import (
    peak_rss_bytes,
    preflight_preparation,
)
from spark_llm_summarization.models import Document, TokenizedDocument
from spark_llm_summarization.summarization.merge import build_merge_plan

ROOT = Path(__file__).resolve().parents[2]
MODULE = "spark_llm_summarization.experiments.preparation_preflight"


class PreparationPreflightTests(unittest.TestCase):
    def setUp(self):
        self.config = load_config(ROOT / "configs/development-two-gpu.toml")
        self.sources = (
            Document("long", "GAO", "long source", "long reference"),
            Document("short", "CRS", "short source", "short reference"),
        )
        self.tokenized = (
            TokenizedDocument("long", tuple(range(10000))),
            TokenizedDocument("short", (1, 2, 3)),
        )
        records = [
            {
                "document_id": source.document_id,
                "source": source.source,
                "source_token_count": document.token_count,
                "text_sha256": text_hash(source.text),
                "reference_sha256": text_hash(source.reference_summary),
            }
            for source, document in zip(self.sources, self.tokenized, strict=True)
        ]
        self.manifest = {
            "format_version": 1,
            "profile": "high",
            "documents": records,
            "selection": {
                "evaluation_document_count": 2,
                "source_quotas": {"GAO": 1, "CRS": 1},
            },
            "statistics": workload_statistics(records),
        }
        self.plans = {
            document.document_id: build_merge_plan(
                document.document_id,
                (document.token_count + 2047) // 2048,
                fan_in=2,
            )
            for document in self.tokenized
        }

    def prepare(self, config, manifest, *, timings):
        timings["source_tokenization_seconds"] = 0.25

        return self.sources, self.tokenized, self.plans

    def test_receipt_covers_payloads_partitions_and_multilevel_graph(self):
        with (
            patch(MODULE + ".prepare_workload", side_effect=self.prepare),
            patch("pyspark.SparkContext", side_effect=AssertionError("Spark used")),
        ):
            receipt = preflight_preparation(self.config, self.manifest)

        self.assertEqual(receipt["document_count"], 2)
        self.assertEqual(receipt["total_source_tokens"], 10003)
        self.assertEqual(
            receipt["preparation_components_seconds"],
            {"source_tokenization_seconds": 0.25},
        )
        graph = receipt["request_graph"]
        self.assertEqual(graph["maximum_source_chunks_per_document"], 5)
        self.assertEqual(graph["maximum_merge_levels"], 3)
        self.assertEqual(graph["logical_chunk_calls"], 6)
        self.assertEqual(graph["logical_merge_calls"], 4)
        self.assertEqual(graph["maximum_merge_child_content_tokens_bound"], 512)

        serialization = receipt["serialization"]
        serializer = CloudPickleSerializer()
        self.assertEqual(
            serialization["serialized_tokenized_documents_bytes"],
            len(serializer.dumps(self.tokenized)),
        )
        self.assertEqual(
            serialization["serialized_merge_plans_bytes"],
            len(serializer.dumps(self.plans)),
        )
        placements = serialization["placements"]
        self.assertEqual(
            [
                (record["partition_count"], record["partition_policy"])
                for record in placements
            ],
            [
                (count, policy)
                for count in (3, 12, 48)
                for policy in ("equal_count", "token_balanced")
            ],
        )

        for placement in placements:
            partitions = placement["partitions"]
            self.assertEqual(len(partitions), placement["partition_count"])
            self.assertEqual(sum(row["document_count"] for row in partitions), 2)
            self.assertEqual(
                sum(row["source_token_count"] for row in partitions), 10003
            )
            empty = [row for row in partitions if row["document_count"] == 0]
            self.assertTrue(empty)
            self.assertEqual(
                empty[0]["serialized_keyed_payload_bytes"], len(serializer.dumps([]))
            )

        serialized_receipt = json.dumps(receipt)
        self.assertNotIn("long source", serialized_receipt)
        self.assertNotIn("token_ids", serialized_receipt)
        self.assertFalse(receipt["execution"]["model_weights_loaded"])

    def test_rejects_changed_content_token_counts_and_graph_coverage(self):
        original_sources, original_tokens, original_plans = (
            self.sources,
            self.tokenized,
            self.plans,
        )
        invalid_preparations = [
            (self.sources[::-1], self.tokenized, self.plans),
            (
                (Document("long", "GAO", "changed", "long reference"), self.sources[1]),
                self.tokenized,
                self.plans,
            ),
            (
                self.sources,
                (TokenizedDocument("long", (1,)), self.tokenized[1]),
                self.plans,
            ),
            (self.sources, self.tokenized, {"long": self.plans["long"]}),
            (
                self.sources,
                self.tokenized,
                {**self.plans, "long": build_merge_plan("long", 1, fan_in=2)},
            ),
        ]

        for prepared in invalid_preparations:
            with self.subTest(prepared=prepared[0][0].text):
                with patch(MODULE + ".prepare_workload", return_value=prepared):
                    with self.assertRaises(ValueError):
                        preflight_preparation(self.config, self.manifest)

        self.assertEqual(self.sources, original_sources)
        self.assertEqual(self.tokenized, original_tokens)
        self.assertEqual(self.plans, original_plans)

    def test_rejects_invalid_scope_before_preparation(self):
        with patch(MODULE + ".prepare_workload") as prepare:
            for counts in ((), (3, 3), (0,), (True,), (3.0,)):
                with self.subTest(counts=counts):
                    with self.assertRaisesRegex(ValueError, "Partition counts"):
                        preflight_preparation(
                            self.config, self.manifest, partition_counts=counts
                        )

            independent_config = deepcopy(self.config)
            independent_config["execution"]["scheduling_mode"] = "independent_chunks"

            with self.assertRaises(ValueError):
                preflight_preparation(independent_config, self.manifest)

            prepare.assert_not_called()

    def test_peak_rss_uses_platform_units(self):
        for platform, expected in (("linux", 123 * 1024), ("darwin", 123)):
            with (
                self.subTest(platform=platform),
                patch(MODULE + ".sys.platform", platform),
                patch(
                    MODULE + ".resource.getrusage",
                    return_value=SimpleNamespace(ru_maxrss=123),
                ),
            ):
                self.assertEqual(peak_rss_bytes(), expected)

    def test_cli_rejects_changed_inputs_without_publishing_receipt(self):
        specification = importlib.util.spec_from_file_location(
            "preflight_preparation_cli", ROOT / "scripts/preflight_preparation.py"
        )
        cli = importlib.util.module_from_spec(specification)
        specification.loader.exec_module(cli)

        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "receipt.json"
            manifest = Path(temporary) / "manifest.json"
            manifest.write_text(json.dumps(self.manifest))
            arguments = [
                "preflight_preparation.py",
                "--config",
                str(ROOT / "configs/development-two-gpu.toml"),
                "--manifest",
                str(manifest),
                "--output",
                str(output),
            ]

            with (
                patch("sys.argv", arguments),
                patch.object(cli, "_source_hashes", return_value={"source.py": "same"}),
                patch(
                    "spark_llm_summarization.artifacts.file_sha256",
                    side_effect=["config", "manifest", "changed", "manifest"],
                ),
                patch(MODULE + ".preflight_preparation", return_value={}),
                patch.dict("os.environ", {}),
            ):
                with self.assertRaisesRegex(ValueError, "changed during preparation"):
                    cli.main()

            self.assertFalse(output.exists())


if __name__ == "__main__":
    unittest.main()
