"""Keep calibration separate from benchmark claims and preserve all plotted observations."""

import hashlib
import importlib.util
import json
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest import mock

from spark_llm_summarization.experiments.study_diagnostics import checked_inputs
from spark_llm_summarization.publication.calibration import (
    CalibrationAssets,
    checked_calibration,
    checked_scalar_capacity,
)


ROOT = Path(__file__).resolve().parents[2]


class CalibrationPublicationTests(unittest.TestCase):
    def test_calibration_does_not_pass_default_benchmark_scope(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            documents = {
                "calibration-export/provenance.json": dict(
                    purpose="calibration",
                    complete=True,
                    campaign_id="test",
                    input_files={},
                    output_files={},
                ),
                "calibration-export/campaign-summary.json": dict(
                    complete=True,
                    campaign_id="test",
                    run_states={"success": 1},
                    attempt_states={"success": 1},
                ),
                "calibration-quality/provenance.json": dict(
                    input_files={}, output_files={}
                ),
                "calibration-quality/quality-report.json": dict(
                    campaign_id="test",
                    acceptance=dict(
                        structural_validation="pass",
                        assessed_comparisons=1,
                        required_comparisons=1,
                    ),
                ),
            }
            for name, value in documents.items():
                path = root / name
                path.parent.mkdir(exist_ok=True)
                path.write_text(json.dumps(value))

            with self.assertRaisesRegex(ValueError, "benchmark evidence"):
                checked_inputs(root, "calibration")

            report, _, _ = checked_inputs(root, "calibration", purpose="calibration")
            self.assertTrue(report["complete"])

    def test_original_timing_and_missing_quality_pairs_cannot_be_published(self):
        source = ROOT / "evidence/input-volume-calibration"
        for fault in ("timing", "quality"):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                target = root / "evidence/input-volume-calibration"
                shutil.copytree(source, target)
                if fault == "timing":
                    next(
                        target.glob("original/attempts/*/*/result/timing.json")
                    ).write_text("{}")
                else:
                    analysis = json.loads((target / "analysis.json").read_text())
                    analysis["acceptance"]["assessed_comparisons"] = 11
                    content = json.dumps(analysis).encode()
                    (target / "analysis.json").write_bytes(content)
                    manifest = json.loads((target / "manifest.json").read_text())
                    manifest["files"]["analysis.json"] = hashlib.sha256(
                        content
                    ).hexdigest()
                    (target / "manifest.json").write_text(json.dumps(manifest))

                with self.assertRaises(ValueError):
                    checked_calibration(root, "input-volume-calibration")

    def test_scalar_capacity_retains_exact_tested_sizes_and_three_workers(self):
        rows = checked_scalar_capacity(ROOT)
        self.assertEqual([row["source_tokens"] for row in rows], [18000, 20000, 24000])
        self.assertTrue(all(row["workers_passed"] == 3 for row in rows))
        self.assertTrue(
            all(
                row["peaks"]["chunk_batch"]["peak_reserved_bytes"]
                >= row["peaks"]["chunk_batch"]["peak_allocated_bytes"]
                for row in rows
            )
        )

    @unittest.skipUnless(importlib.util.find_spec("matplotlib"), "Analysis extra")
    def test_all_calibration_points_are_visible_without_repetition_intervals(self):
        from matplotlib import pyplot as plt

        figures = []
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary)
            (output / "tables").mkdir()
            (output / "data").mkdir()
            with mock.patch(
                "spark_llm_summarization.publication.calibration.save_plot",
                side_effect=lambda figure, *_: figures.append(figure),
            ):
                CalibrationAssets(ROOT, output).render()
            for axis, expected_count in zip(figures[0].axes, (9, 4), strict=True):
                points = [
                    point
                    for collection in axis.collections
                    for point in collection.get_offsets()
                ]
                self.assertEqual(len(points), expected_count)
                lower, upper = axis.get_ylim()
                self.assertTrue(all(lower <= value <= upper for _, value in points))
            data = json.loads((output / "data/calibration_data.json").read_text())
            self.assertEqual(data["purpose"], "supporting_calibration")
            self.assertEqual(data["input_volume"]["repetitions_per_condition"], 1)
            self.assertEqual(len(data["tables"]["large-scalar"]), 5)
        plt.close(figures[0])
