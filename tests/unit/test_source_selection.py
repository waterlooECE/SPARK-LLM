"""Reject source leakage and changed workload realizations before a fresh study."""

from contextlib import redirect_stderr, redirect_stdout
from copy import deepcopy
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from spark_llm_summarization.artifacts import json_bytes
from spark_llm_summarization.data.source_selection import (
    build_fresh_natural_workload,
    replay_fresh_workloads,
)
from spark_llm_summarization.data.workload_manifest import (
    text_hash,
    validate_workload_manifest,
    workload_statistics,
)


ROOT = Path(__file__).resolve().parents[2]


def fixture():
    records = [
        dict(
            document_id=f"doc-{number:03}",
            source="GAO" if number % 2 else "CRS",
            source_token_count=100 + 10 * number,
            text_sha256=text_hash(f"source-{number}"),
            reference_sha256=text_hash(f"reference-{number}"),
        )
        for number in range(60)
    ]
    records.append(dict(records[10], document_id="z-alias"))
    records.append(dict(records[0], document_id="empty", source_token_count=0))
    index = dict(
        format_version=1,
        metadata=dict(
            dataset=dict(revision="dataset-pin"), tokenizer=dict(revision="model-pin")
        ),
        records=records,
        statistics=workload_statistics(records),
    )
    index_bytes = json_bytes(index)
    index_hash = hashlib.sha256(index_bytes).hexdigest()

    def manifest(profile, rows, selection):
        return dict(
            format_version=1,
            profile=profile,
            metadata=deepcopy(index["metadata"]),
            corpus_index_sha256=index_hash,
            documents=deepcopy(rows),
            statistics=workload_statistics(rows),
            selection=selection,
        )

    old_calibration_hashes = sorted(row["text_sha256"] for row in records[:3])
    benchmark = manifest(
        "high",
        records[5:10],
        dict(evaluation_document_count=5, source_quotas=dict(GAO=3, CRS=2)),
    )
    natural = manifest(
        "natural",
        records[10:14],
        dict(
            method="uniform_without_replacement",
            seed=42,
            evaluation_document_count=4,
            calibration_document_count=3,
            eligible_document_count=57,
            excluded_empty_reports=1,
            excluded_duplicate_texts=1,
            excluded_calibration_reports=3,
            calibration_text_hashes=old_calibration_hashes,
        ),
    )
    calibration = manifest(
        "calibration", records[3:5], dict(calibration_document_count=2)
    )
    guard = manifest("calibration", records[:5], dict(calibration_document_count=5))
    return index_bytes, guard, [benchmark, natural], [calibration]


class SourceSelectionTests(unittest.TestCase):
    def setUp(self):
        self.inputs = fixture()

    def select(self, *, seed=852101, source_order_seed=852201, inputs=None):
        return build_fresh_natural_workload(
            *(inputs or self.inputs),
            document_count=8,
            seed=seed,
            source_order_seed=source_order_seed,
        )

    def replay(self, manifest, inputs=None):
        index, guard, benchmarks, calibrations = inputs or self.inputs
        return replay_fresh_workloads(
            index, {"candidate": manifest}, guard, benchmarks, calibrations
        )

    def test_selection_uses_both_exclusions_and_a_separate_order_seed(self):
        before = deepcopy(self.inputs)
        selected = self.select()
        reordered = self.select(source_order_seed=9)
        report = self.replay(selected)

        self.assertEqual(self.inputs, before)
        self.assertEqual(selected["selection"]["excluded_calibration_reports"], 5)
        self.assertEqual(
            selected["selection"]["excluded_previously_benchmarked_sources"], 9
        )
        self.assertEqual(selected["selection"]["eligible_document_count"], 46)
        self.assertEqual(selected["selection"]["excluded_duplicate_texts"], 1)
        self.assertEqual(selected["selection"]["excluded_empty_reports"], 1)
        self.assertEqual(
            {row["document_id"] for row in selected["documents"]},
            {row["document_id"] for row in reordered["documents"]},
        )
        self.assertNotEqual(selected["documents"], reordered["documents"])
        self.assertEqual(report["distinct_selected_sources"], 8)
        self.assertFalse(report["raw_source_text_reloaded"])

    def test_membership_does_not_use_lengths_references_or_source_labels(self):
        index = json.loads(self.inputs[0])
        for row in index["records"]:
            if row["document_id"] >= "doc-014" and row["document_id"] < "empty":
                row["source_token_count"] = 100000 - row["source_token_count"]
                row["source"] = "GAO" if row["source"] == "CRS" else "CRS"
                row["reference_sha256"] = text_hash("changed-" + row["document_id"])
        index["statistics"] = workload_statistics(index["records"])
        encoded = json_bytes(index)
        _, guard, benchmarks, calibrations = deepcopy(self.inputs)
        for manifest in [guard, *benchmarks, *calibrations]:
            manifest["corpus_index_sha256"] = hashlib.sha256(encoded).hexdigest()

        changed = self.select(inputs=(encoded, guard, benchmarks, calibrations))
        self.assertEqual(
            [row["document_id"] for row in self.select()["documents"]],
            [row["document_id"] for row in changed["documents"]],
        )

    def test_changed_order_records_controls_and_claimed_exclusions_are_rejected(self):
        for corruption in (
            "order",
            "record",
            "exclusions",
            "seed",
            "order-seed",
            "quota",
        ):
            selected = self.select()
            if corruption == "order":
                selected["documents"].reverse()
            elif corruption == "record":
                selected["documents"][0]["reference_sha256"] = text_hash("changed")
            elif corruption == "exclusions":
                selected["selection"]["previous_benchmark_text_hashes"].pop()
                selected["selection"]["excluded_previously_benchmarked_sources"] -= 1
            elif corruption == "seed":
                selected["selection"]["seed"] += 1
            elif corruption == "order-seed":
                selected["selection"]["source_order_seed"] = True
            else:
                selected["selection"]["source_quotas"] = dict(GAO=4, CRS=4)
            selected["statistics"] = workload_statistics(selected["documents"])

            with self.subTest(corruption=corruption), self.assertRaises(ValueError):
                self.replay(selected)

    def test_history_and_guard_are_checked_against_the_pinned_index(self):
        for corruption in (
            "index-bytes",
            "metadata",
            "history-record",
            "guard",
            "missing-history",
        ):
            encoded, guard, benchmarks, calibrations = deepcopy(self.inputs)
            if corruption == "index-bytes":
                encoded += b"\n"
            elif corruption == "metadata":
                guard["metadata"]["tokenizer"]["revision"] = "wrong-pin"
            elif corruption == "history-record":
                benchmarks[0]["documents"][0]["source_token_count"] += 1
                benchmarks[0]["statistics"] = workload_statistics(
                    benchmarks[0]["documents"]
                )
            elif corruption == "guard":
                guard["documents"][0] = deepcopy(json.loads(encoded)["records"][30])
                guard["statistics"] = workload_statistics(guard["documents"])
            else:
                benchmarks = []

            with self.subTest(corruption=corruption), self.assertRaises(ValueError):
                self.select(inputs=(encoded, guard, benchmarks, calibrations))

    def test_standard_manifest_validation_rejects_declared_benchmark_leakage(self):
        for corruption in ("leak", "missing-control", "count", "order", "hashes"):
            selected = self.select()
            if corruption == "leak":
                selected["documents"][0] = deepcopy(self.inputs[2][0]["documents"][0])
            elif corruption == "missing-control":
                del selected["selection"]["source_order_seed"]
            elif corruption == "count":
                selected["selection"]["excluded_previously_benchmarked_sources"] = True
            elif corruption == "order":
                selected["selection"]["source_order_seed"] = True
            else:
                selected["selection"]["previous_benchmark_text_hashes"].reverse()
            selected["statistics"] = workload_statistics(selected["documents"])

            with self.subTest(corruption=corruption), self.assertRaises(ValueError):
                validate_workload_manifest(selected)

    def test_overlap_is_reported_without_claiming_disjoint_workload_replication(self):
        first = self.select()
        second = self.select(seed=852102, source_order_seed=852202)
        index, guard, benchmarks, calibrations = self.inputs
        first_set = {row["text_sha256"] for row in first["documents"]}
        second_set = {row["text_sha256"] for row in second["documents"]}
        report = replay_fresh_workloads(
            index, dict(first=first, second=second), guard, benchmarks, calibrations
        )

        self.assertEqual(
            report["pairwise_source_overlap"],
            {"first/second": len(first_set & second_set)},
        )
        self.assertEqual(
            report["distinct_selected_sources"], len(first_set | second_set)
        )


class SourceSelectionCommandTests(unittest.TestCase):
    def setUp(self):
        spec = importlib.util.spec_from_file_location(
            "replay_source_selection", ROOT / "scripts/replay_source_selection.py"
        )
        self.command = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.command)

    def test_original_input_checksums_and_paths_cannot_be_bypassed(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary) / "cohort"
            original = directory / "original"
            original.mkdir(parents=True)
            path = original / "workload.json"
            content = b'{"documents": []}'
            path.write_bytes(content)
            digest = hashlib.sha256(content).hexdigest()
            sources = {}

            with mock.patch.object(self.command, "ROOT", Path(temporary)):
                result = self.command._original_json(
                    directory, "workload.json", {"workload.json": digest}, sources
                )
                self.assertEqual(result, {"documents": []})
                path.write_bytes(b"{}")
                with self.assertRaisesRegex(ValueError, "checksum"):
                    self.command._original_json(
                        directory, "workload.json", {"workload.json": digest}, {}
                    )
                with self.assertRaisesRegex(ValueError, "original workload"):
                    self.command._original_json(directory, "../outside.json", {}, {})

    def test_cli_writes_new_receipt_and_preserves_all_selection_inputs(self):
        inputs = fixture()
        selected = build_fresh_natural_workload(
            *inputs, document_count=8, seed=7, source_order_seed=9
        )
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            guard = root / "configs/workloads/af/calibration-source-guard.json"
            guard.parent.mkdir(parents=True)
            guard.write_bytes(json_bytes(inputs[1]))
            index = root / "index.json"
            index.write_bytes(inputs[0])
            manifest = root / "candidate.json"
            manifest.write_bytes(json_bytes(selected))
            output = root / "replay.json"
            before = [path.read_bytes() for path in (index, guard, manifest)]
            arguments = [
                "replay_source_selection.py",
                "--index",
                str(index),
                "--manifests",
                str(manifest),
                "--output",
                str(output),
            ]
            with (
                mock.patch.object(self.command, "ROOT", root),
                mock.patch.object(
                    self.command,
                    "retained_exclusion_inputs",
                    return_value=(inputs[2], inputs[3], {}),
                ),
                mock.patch("sys.argv", arguments),
                redirect_stdout(io.StringIO()),
                redirect_stderr(io.StringIO()),
            ):
                self.command.main()
                with self.assertRaises(SystemExit):
                    self.command.main()

            self.assertEqual(
                before, [path.read_bytes() for path in (index, guard, manifest)]
            )
            self.assertEqual(
                json.loads(output.read_text())["distinct_selected_sources"], 8
            )
