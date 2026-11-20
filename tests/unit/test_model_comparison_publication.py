"""Keep complete-cohort comparisons, paired baselines and stopping scope intact."""

import json
from pathlib import Path
import shutil
import tempfile
import unittest

from spark_llm_summarization.artifacts import file_sha256
from spark_llm_summarization.publication.model_comparison import (
    DIRECTORY,
    checked_model_comparison,
    model_charts,
)

ROOT = Path(__file__).resolve().parents[2]


class ModelComparisonPublicationTests(unittest.TestCase):
    def test_speedups_use_each_models_baseline_and_quality_is_not_repeated(self):
        report = checked_model_comparison(ROOT)
        charts = model_charts(report)
        self.assertEqual(len(report["runs"]), 66)
        self.assertEqual(report["quality_verdicts"]["7B"], "inconclusive")
        self.assertEqual(len(charts["M02"]["series"]), 12)
        self.assertEqual(len(charts["M06"]["series"]), 4)
        for series in charts["M02"]["series"]:
            self.assertEqual(series["values"][0], 1.0)
        baseline_caps = {
            row["model"]: row["values"][0] for row in charts["M06"]["series"]
        }
        self.assertEqual(baseline_caps, {"1.5B": 19.6, "7B": 3.0})

    def test_rebound_partial_cohort_and_wrong_model_baseline_are_rejected(self):
        for fault in ("missing_run", "wrong_baseline"):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                directory = root / DIRECTORY
                shutil.copytree(ROOT / DIRECTORY, directory)
                path = directory / "comparison.json"
                report = json.loads(path.read_text())
                if fault == "missing_run":
                    report["runs"].pop()
                    expected = "33-run model cohorts"
                else:
                    row = next(row for row in report["runs"] if row["model"] == "7B")
                    row["paired_speedup"] /= 2
                    expected = "different baseline"
                path.write_text(json.dumps(report))
                manifest_path = directory / "manifest.json"
                manifest = json.loads(manifest_path.read_text())
                manifest["files"]["comparison.json"] = file_sha256(path)
                manifest_path.write_text(json.dumps(manifest))

                with self.assertRaisesRegex(ValueError, expected):
                    checked_model_comparison(root)
