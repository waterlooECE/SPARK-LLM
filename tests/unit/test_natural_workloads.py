from contextlib import redirect_stderr, redirect_stdout
from copy import deepcopy
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from spark_llm_summarization.artifacts import digest, json_bytes, read_json
from spark_llm_summarization.config import load_config
from spark_llm_summarization.data.size_workloads import build_size_family
from spark_llm_summarization.data.workloads import (
    build_corpus_index,
    build_natural_workload,
    text_hash,
    validate_workload_manifest,
    verify_workloads,
    workload_statistics,
)
from spark_llm_summarization.experiments.runner import freeze_campaign
from spark_llm_summarization.models import Document


ROOT = Path(__file__).resolve().parents[2]


class CharacterTokenizer:
    def count_tokens(self, text):
        return len(text)


class NaturalWorkloadTests(unittest.TestCase):
    def setUp(self):
        config = load_config(ROOT / "configs/default.toml")
        metadata = dict(
            dataset={
                key: config["dataset"][key]
                for key in ("name", "config", "split", "revision")
            },
            tokenizer=dict(
                name=config["model"]["name"],
                revision=config["model"]["revision"],
                packages={},
            ),
        )
        self.documents = [
            Document(
                document_id=f"report-{i:03d}",
                source="GAO" if i < 10 else "CRS",
                text=f"Café 中文 {i}: " + "source " * (50000 if i == 39 else i + 1),
                reference_summary=f"Reference {i}",
            )
            for i in range(40)
        ]
        self.tokenizer = CharacterTokenizer()
        self.index = build_corpus_index(
            self.documents, self.tokenizer, metadata=metadata
        )
        rows = deepcopy(self.index["records"][:3])
        self.calibration = dict(
            format_version=1,
            profile="calibration",
            metadata=deepcopy(metadata),
            documents=rows,
            selection=dict(calibration_document_count=len(rows)),
            statistics=workload_statistics(rows),
        )

    def select(self, **kwargs):
        return build_natural_workload(
            self.index, self.calibration, document_count=12, **kwargs
        )

    def test_selection_is_seeded_order_independent_and_preserves_input_records(self):
        before = deepcopy(self.index)
        first = self.select()
        reversed_index = deepcopy(self.index)
        reversed_index["records"].reverse()

        self.assertEqual(
            first,
            build_natural_workload(reversed_index, self.calibration, document_count=12),
        )
        self.assertNotEqual(first["documents"], self.select(seed=7)["documents"])
        self.assertEqual(self.index, before)
        originals = {row["document_id"]: row for row in self.index["records"]}

        self.assertTrue(
            all(row == originals[row["document_id"]] for row in first["documents"])
        )
        self.assertEqual(first["statistics"], workload_statistics(first["documents"]))
        self.assertEqual(first["selection"]["eligible_document_count"], 37)
        self.assertNotIn("source_quotas", first["selection"])
        self.assertNotIn("target_cvs", first["selection"])

    def test_sampling_does_not_depend_on_lengths_source_labels_or_reference_contents(
        self,
    ):
        first = self.select()
        changed = deepcopy(self.index)
        calibration_ids = {row["document_id"] for row in self.calibration["documents"]}

        for i, row in enumerate(changed["records"]):
            if row["document_id"] not in calibration_ids:
                row["source_token_count"] = 1000000 - i
                row["source"] = "CRS" if row["source"] == "GAO" else "GAO"
                row["reference_sha256"] = text_hash(f"changed-reference-{i}")

        other = build_natural_workload(changed, self.calibration, document_count=12)

        self.assertEqual(
            [row["document_id"] for row in first["documents"]],
            [row["document_id"] for row in other["documents"]],
        )

    def test_empty_duplicate_and_calibration_aliases_are_excluded_without_length_filtering(
        self,
    ):
        duplicate = deepcopy(self.index["records"][5])
        duplicate["document_id"] = "duplicate-evaluation"
        alias = deepcopy(self.calibration["documents"][0])
        alias["document_id"] = "calibration-alias"
        empty = dict(
            alias, document_id="empty", source_token_count=0, text_sha256=text_hash("")
        )
        self.index["records"].extend([duplicate, alias, empty])
        natural = build_natural_workload(
            self.index, self.calibration, document_count=37
        )
        selection = natural["selection"]

        self.assertEqual(selection["excluded_empty_reports"], 1)
        self.assertEqual(selection["excluded_duplicate_texts"], 2)
        self.assertEqual(selection["excluded_calibration_reports"], 3)
        selected = {row["text_sha256"] for row in natural["documents"]}

        self.assertFalse(selected & set(selection["calibration_text_hashes"]))
        self.assertEqual(len(selected), 37)
        self.assertIn(self.index["records"][39]["text_sha256"], selected)
        self.assertGreater(natural["statistics"]["max_source_tokens"], 32768)

    def test_invalid_counts_seed_provenance_and_calibration_records_fail(self):
        for controls in (
            dict(document_count=1),
            dict(document_count=38),
            dict(document_count=True),
            dict(document_count=12, seed=True),
            dict(document_count=12, seed=1.5),
        ):
            with self.subTest(controls=controls), self.assertRaises(ValueError):
                build_natural_workload(self.index, self.calibration, **controls)

        changed = deepcopy(self.calibration)
        changed["metadata"]["dataset"]["revision"] = "0" * 40

        with self.assertRaisesRegex(ValueError, "provenance"):
            build_natural_workload(self.index, changed)

        changed = deepcopy(self.calibration)
        changed["documents"][0]["reference_sha256"] = text_hash("changed")

        with self.assertRaisesRegex(ValueError, "records differ"):
            build_natural_workload(self.index, changed)

        with self.assertRaisesRegex(ValueError, "calibration manifest"):
            build_natural_workload(self.index, self.select())

    def test_manifest_validation_rejects_leakage_repeated_content_and_invalid_sampling_controls(
        self,
    ):
        for corruption in (
            "calibration_overlap",
            "duplicate_content",
            "method",
            "seed",
            "pool_count",
            "quota",
            "exclusion_hash",
        ):
            manifest = self.select()

            if corruption == "calibration_overlap":
                manifest["documents"][0] = deepcopy(self.calibration["documents"][0])
            elif corruption == "duplicate_content":
                manifest["documents"][0]["text_sha256"] = manifest["documents"][1][
                    "text_sha256"
                ]
            elif corruption == "method":
                manifest["selection"]["method"] = "length_targeted"
            elif corruption == "seed":
                manifest["selection"]["seed"] = True
            elif corruption == "pool_count":
                manifest["selection"]["eligible_document_count"] = 1
            elif corruption == "quota":
                manifest["selection"]["source_quotas"] = manifest["statistics"][
                    "source_counts"
                ]
            else:
                manifest["selection"]["calibration_text_hashes"][0] = "invalid"

            manifest["statistics"] = workload_statistics(manifest["documents"])
            with self.subTest(corruption=corruption), self.assertRaises(ValueError):
                validate_workload_manifest(manifest)

    def test_replay_restores_whole_documents_and_rejects_changed_references(self):
        manifest = self.select()
        inputs = dict(calibration=self.calibration, natural=manifest)
        replayed = verify_workloads(inputs, reversed(self.documents), self.tokenizer)
        originals = {document.document_id: document for document in self.documents}

        self.assertEqual(
            replayed["natural"],
            [originals[row["document_id"]] for row in manifest["documents"]],
        )
        changed = deepcopy(manifest)
        changed["documents"][0]["reference_sha256"] = text_hash("changed")

        with self.assertRaisesRegex(ValueError, "changed"):
            verify_workloads(dict(natural=changed), self.documents, self.tokenizer)

    def test_length_matched_size_family_cannot_be_labeled_as_a_natural_sample(self):
        with self.assertRaisesRegex(ValueError, "matched low/moderate/high"):
            build_size_family(self.index, self.select(), self.calibration, [12, 24])

    def test_cli_preserves_input_checksums_reproduces_output_and_refuses_overwrite(
        self,
    ):
        import scripts.prepare_data as prepare_data

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "index.json").write_bytes(json_bytes(self.index))
            (root / "calibration.json").write_bytes(json_bytes(self.calibration))
            argv = [
                "prepare_data",
                "natural",
                "--index",
                str(root / "index.json"),
                "--calibration",
                str(root / "calibration.json"),
                "--documents",
                "12",
                "--seed",
                "42",
            ]

            def select(output):
                with (
                    patch("sys.argv", [*argv, "--output", str(output)]),
                    redirect_stdout(io.StringIO()),
                    patch.object(
                        prepare_data,
                        "tokenizer_for",
                        side_effect=AssertionError("Unexpected tokenizer"),
                    ),
                    patch.object(
                        prepare_data,
                        "resolve_raw_files",
                        side_effect=AssertionError("Unexpected corpus load"),
                    ),
                ):
                    prepare_data.main()

            output = root / "natural.json"
            select(output)
            select(root / "second.json")
            before = output.read_bytes()

            self.assertEqual(before, (root / "second.json").read_bytes())
            manifest = read_json(output)

            self.assertEqual(
                manifest["corpus_index_sha256"],
                digest((root / "index.json").read_bytes()),
            )
            self.assertEqual(
                manifest["calibration_manifest_sha256"],
                digest((root / "calibration.json").read_bytes()),
            )
            with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as error:
                select(output)

            self.assertEqual(error.exception.code, 2)
            self.assertEqual(output.read_bytes(), before)

    def test_benchmark_freezer_accepts_one_shared_natural_manifest_for_both_policies(
        self,
    ):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "natural.json").write_bytes(json_bytes(self.select()))
            (root / "calibration.json").write_bytes(json_bytes(self.calibration))
            lines = [
                "format_version=1",
                f"base_config={json.dumps(str(ROOT / 'configs/default.toml'))}",
                'purpose="benchmark"',
                "repetitions=3",
                "run_order_seed=42",
                'calibration_manifest="calibration.json"',
                "[exclusion_rules]",
                'external="Documented unrelated activity"',
            ]
            for policy in ("equal_count", "token_balanced"):
                lines += [
                    "[[conditions]]",
                    f'id="natural-{policy}"',
                    'manifest="natural.json"',
                    f'partition_policy="{policy}"',
                ]

            (root / "spec.toml").write_text("\n".join(lines))
            plan = freeze_campaign(root / "spec.toml", root / "campaign")

            self.assertEqual(len(plan["order"]), 6)
            self.assertEqual(
                {condition["profile"] for condition in plan["conditions"]}, {"natural"}
            )
            self.assertEqual(
                len({condition["manifest_sha256"] for condition in plan["conditions"]}),
                1,
            )


if __name__ == "__main__":
    unittest.main()
