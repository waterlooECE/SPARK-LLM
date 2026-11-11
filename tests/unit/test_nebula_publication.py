"""Reject changes to the completed single-GPU study's publication evidence."""

import json
from pathlib import Path
import shutil
import tempfile
import unittest

from spark_llm_summarization.artifacts import file_sha256
from spark_llm_summarization.publication.nebula import checked_nebula

ROOT = Path(__file__).resolve().parents[2]


class NebulaPublicationTests(unittest.TestCase):
    def test_completed_study_retains_all_conditions_and_declared_pairs(self):
        data = checked_nebula(ROOT)

        self.assertEqual(len(data["observations"]), 33)
        self.assertEqual(len(data["quality_comparisons"]), 45)
        self.assertEqual(data["acceptance"]["status"], "inconclusive")

    def test_rehashed_edits_cannot_remove_pairs_or_replace_timing_and_rates(self):
        for fault in ("missing-run", "missing-pair", "timing", "throughput"):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                directory = root / "evidence/nebula-input-shape"
                shutil.copytree(ROOT / "evidence/nebula-input-shape", directory)
                path = directory / "analysis.json"
                data = json.loads(path.read_text())
                if fault == "missing-run":
                    data["observations"].pop()
                elif fault == "missing-pair":
                    data["quality_comparisons"].pop()
                elif fault == "timing":
                    data["observations"][0]["complete_job_seconds"] += 10
                else:
                    data["observations"][0]["generated_tokens_per_second"] *= 2

                path.write_text(json.dumps(data))
                manifest_path = directory / "manifest.json"
                manifest = json.loads(manifest_path.read_text())
                manifest["files"]["analysis.json"] = file_sha256(path)
                manifest_path.write_text(json.dumps(manifest))

                with self.assertRaises(ValueError):
                    checked_nebula(root)
