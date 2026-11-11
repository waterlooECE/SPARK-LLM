"""Keep the automated publication subset complete and reproducible."""

import csv
import json
from pathlib import Path
import shutil
import tempfile
import unittest

from spark_llm_summarization.artifacts import file_sha256
from spark_llm_summarization.publication.nebula_quality import (
    DIRECTORY,
    checked_quality_pilot,
    quality_pilot_latex,
)

ROOT = Path(__file__).resolve().parents[2]


class AutomatedQualityPublicationTests(unittest.TestCase):
    def test_paired_means_keep_unique_outputs_and_truncation_explicit(self):
        data = checked_quality_pilot(ROOT)

        self.assertEqual(data["memberships"], 72)
        self.assertEqual(data["unique_outputs"], 63)
        self.assertEqual(data["truncated_unique_outputs"], 24)
        self.assertEqual(data["truncation_totals"]["bart_targets"], 0)
        self.assertAlmostEqual(data["conditions"][1]["mean_paired_change"], -0.0205230)
        self.assertAlmostEqual(data["conditions"][2]["mean_paired_change"], 0.001600846)
        self.assertEqual(data["slide_table"][1][1], "-4.57231")
        self.assertIn("-4.57231", quality_pilot_latex(data))
        self.assertIn("inconclusive", data["interpretation"])

    def test_rebound_csv_cannot_silently_drop_a_scored_pair(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory = root / DIRECTORY
            shutil.copytree(ROOT / DIRECTORY, directory)
            path = directory / "scores.csv"
            with path.open() as stream:
                reader = csv.DictReader(stream)
                fields = reader.fieldnames
                rows = list(reader)

            with path.open("w", newline="") as stream:
                writer = csv.DictWriter(stream, fieldnames=fields)
                writer.writeheader()
                writer.writerows(rows[:-1])
            manifest_path = directory / "manifest.json"
            manifest = json.loads(manifest_path.read_text())
            manifest["files"]["scores.csv"] = file_sha256(path)
            manifest_path.write_text(json.dumps(manifest))

            with self.assertRaisesRegex(ValueError, "all unique outputs"):
                checked_quality_pilot(root)

    def test_unrelated_files_cannot_change_the_automated_publication(self):
        expected = checked_quality_pilot(ROOT)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory = root / DIRECTORY
            shutil.copytree(ROOT / DIRECTORY, directory)
            (directory / "unrelated.json").write_text('{"unexpected_score": 9999}')

            self.assertEqual(checked_quality_pilot(root), expected)
