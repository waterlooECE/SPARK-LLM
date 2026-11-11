"""Keep the new cohort distinct and reject altered controls or stopping counts."""

import json
from pathlib import Path
import shutil
import tempfile
import unittest

from spark_llm_summarization.artifacts import file_sha256
from spark_llm_summarization.publication.nebula import (
    CAMPAIGN_ID,
    FOLLOWUP_CAMPAIGN_ID,
    FOLLOWUP_DIRECTORY,
    checked_nebula,
)
from spark_llm_summarization.publication.nebula_1024 import (
    checked_followup,
    followup_charts,
    followup_tables,
)

ROOT = Path(__file__).resolve().parents[2]


class NebulaFollowupPublicationTests(unittest.TestCase):
    def test_separate_cohorts_preserve_paired_baselines_and_quality_limits(self):
        earlier = checked_nebula(ROOT)
        followup = checked_followup(ROOT)
        self.assertEqual(earlier["campaign_id"], CAMPAIGN_ID)
        self.assertEqual(followup["campaign_id"], FOLLOWUP_CAMPAIGN_ID)
        self.assertEqual(len(followup["observations"]), 33)
        self.assertEqual(followup["acceptance"]["status"], "inconclusive")

        charts = followup_charts(followup)
        by_run = {run["run_id"]: run for run in followup["observations"]}
        for series in charts["Q07"]["series"]:
            repetition = int(series["name"][-1])
            baseline = by_run[f"r{repetition:03d}-s2048-b1"]
            for width, value in zip(series["xValues"], series["values"], strict=True):
                size, batch = (
                    (2048, width) if series["arm"] == "batch" else (2048 * width, 1)
                )
                candidate = by_run[f"r{repetition:03d}-s{size}-b{batch}"]
                self.assertEqual(
                    value,
                    baseline["complete_job_seconds"]
                    / candidate["complete_job_seconds"],
                )
        self.assertEqual(charts["Q08"]["series"][0]["values"][0], 19.6)
        self.assertEqual(
            followup_tables(ROOT, followup)["Q06"][1], ["2,048 × 1", "427", "98"]
        )

    def test_wrong_budget_cannot_select_the_new_campaign(self):
        with self.assertRaisesRegex(ValueError, "declared cohort"):
            checked_nebula(ROOT, campaign_id=FOLLOWUP_CAMPAIGN_ID, output_budget=256)

    def test_rebound_merge_controls_still_fail_the_scientific_guard(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory = root / FOLLOWUP_DIRECTORY
            shutil.copytree(ROOT / FOLLOWUP_DIRECTORY, directory)
            path = directory / "receipts.json"
            receipts = json.loads(path.read_text())
            next(iter(receipts.values()))["config"]["merge"]["max_source_tokens"] = (
                32000
            )
            path.write_text(json.dumps(receipts))
            manifest = json.loads((directory / "manifest.json").read_text())
            manifest["files"]["receipts.json"] = file_sha256(path)
            (directory / "manifest.json").write_text(json.dumps(manifest))

            with self.assertRaisesRegex(ValueError, "merge or generation controls"):
                checked_followup(root)

    def test_rebound_stopping_totals_cannot_disagree_with_document_rows(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory = root / FOLLOWUP_DIRECTORY
            shutil.copytree(ROOT / FOLLOWUP_DIRECTORY, directory)
            quality = directory / "quality-review"
            path = quality / "screen.json"
            screen = json.loads(path.read_text())
            screen["conditions"][0]["counts"]["hit_token_cap"] += 1
            path.write_text(json.dumps(screen))
            manifest = json.loads((quality / "manifest.json").read_text())
            manifest["files"]["screen.json"] = file_sha256(path)
            (quality / "manifest.json").write_text(json.dumps(manifest))

            with self.assertRaisesRegex(ValueError, "Stopping counts differ"):
                checked_followup(root)
