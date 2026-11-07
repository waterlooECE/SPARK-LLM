"""Check AF publication denominators, complete pairs and receipt consistency."""

import csv
import json
from pathlib import Path
import shutil
import tempfile
import unittest

from spark_llm_summarization.artifacts import file_sha256
from spark_llm_summarization.publication.af import af_chart_data, summarize_af
from spark_llm_summarization.publication.af_evidence import DIRECTORY, checked_af

ROOT = Path(__file__).resolve().parents[2]


class AFPublicationTests(unittest.TestCase):
    def test_all_pairs_match_original_export_and_use_allocated_gpu_time(self):
        data = summarize_af(ROOT)
        with (ROOT / DIRECTORY / "tables/policy-pairs.csv").open() as stream:
            original = list(csv.DictReader(stream))
        expected = {
            (row["equal_count_run"], row["token_balanced_run"]): float(
                row["percent_time_saved"]
            )
            for row in original
        }
        actual = {
            (row["equal_count_run"], row["token_balanced_run"]): row[
                "percent_time_saved"
            ]
            for row in data["policy_pairs"]
        }
        self.assertEqual(actual.keys(), expected.keys())
        for pair, value in actual.items():
            self.assertAlmostEqual(value, expected[pair], places=12)
        self.assertEqual(len(actual), 27)
        self.assertEqual(len(data["quality_comparisons"]), 63)
        charts = af_chart_data(data)
        self.assertEqual(
            sum(len(series["values"]) for series in charts["F01"]["series"]), 27
        )
        for identifier in ("F02", "F03", "F04"):
            chart = charts[identifier]
            for series in chart["series"]:
                repetition = int(series["name"][-1])
                runs = sorted(
                    (
                        run
                        for run in data["observations"]
                        if run["draw"].upper() in chart["title"]
                        and run["policy"] == series["policy"]
                        and run["repetition"] == repetition
                    ),
                    key=lambda run: run["partitions"],
                )
                for value, run in zip(series["values"], runs, strict=True):
                    self.assertAlmostEqual(
                        value, run["documents_per_allocated_gpu_hour"], places=12
                    )

    def test_missing_declared_quality_pair_cannot_pass_with_refreshed_checksum(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory = root / DIRECTORY
            shutil.copytree(ROOT / DIRECTORY, directory)
            path = directory / "quality.json"
            quality = json.loads(path.read_text())
            quality["comparisons"].pop()
            path.write_text(json.dumps(quality))
            self.refresh_hash(directory, "quality.json")

            with self.assertRaisesRegex(ValueError, "comparisons are missing"):
                checked_af(root)

    def test_modified_elapsed_value_is_rejected_against_original_receipt(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory = root / DIRECTORY
            shutil.copytree(ROOT / DIRECTORY, directory)
            path = directory / "tables/runs.csv"
            with path.open() as stream:
                reader = csv.DictReader(stream)
                fields, rows = reader.fieldnames, list(reader)
            rows[0]["complete_job_seconds"] = "1.0"
            with path.open("w") as stream:
                writer = csv.DictWriter(stream, fieldnames=fields)
                writer.writeheader()
                writer.writerows(rows)
            self.refresh_hash(directory, "tables/runs.csv")

            with self.assertRaisesRegex(ValueError, "AF timing or controls differ"):
                checked_af(root)

    @staticmethod
    def refresh_hash(directory, name):
        path = directory / "manifest.json"
        manifest = json.loads(path.read_text())
        manifest["retained_files"][name] = file_sha256(directory / name)
        path.write_text(json.dumps(manifest))
