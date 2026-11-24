"""Keep missing chunk-size evidence explicit and every measured point visible."""

from copy import deepcopy
import importlib.util
import json
from pathlib import Path
import shutil
from statistics import median
import tempfile
import unittest
from unittest import mock

from spark_llm_summarization.experiments.chunk_size_review import validate_comparisons
from spark_llm_summarization.publication.chunk_sizes import (
    ChunkSizeAssets,
    checked_chunk_sizes,
)


ROOT = Path(__file__).resolve().parents[2]
EVIDENCE = ROOT / "evidence/chunk-size-benchmark"


class ChunkSizeReviewTests(unittest.TestCase):
    def setUp(self):
        self.data = json.loads((EVIDENCE / "analysis.json").read_text())
        self.report = dict(
            campaign_id=self.data["campaign_id"],
            purpose="benchmark",
            complete=False,
            runs=[dict(run, state="success") for run in self.data["observations"]]
            + self.data["unavailable_runs"],
        )
        self.quality = dict(
            campaign_id=self.data["campaign_id"],
            planned_runs=30,
            acceptance=self.data["acceptance"],
            runs=self.data["observations"],
            comparisons=self.data["quality_comparisons"],
        )
        self.deferrals = json.loads((EVIDENCE / "deferral-review.json").read_text())

    def test_missing_cell_stays_unavailable_with_all_required_pairs(self):
        validate_comparisons(self.report, self.quality, self.deferrals)

        decisions = self.quality["acceptance"]["comparisons"]
        self.assertEqual(sum(pair["status"] == "fail" for pair in decisions), 6)
        self.assertEqual(
            sum(pair["status"] == "inconclusive" for pair in decisions), 33
        )
        self.assertFalse(self.report["complete"])

    def test_missing_pair_or_unreviewed_failed_run_cannot_pass(self):
        for fault in ("pair", "deferral", "completion", "structural"):
            with self.subTest(fault=fault):
                report, quality, deferrals = deepcopy(
                    (self.report, self.quality, self.deferrals)
                )
                if fault == "pair":
                    quality["comparisons"].pop()
                elif fault == "deferral":
                    deferrals["conditions"] = []
                elif fault == "completion":
                    report["complete"] = True
                else:
                    quality["acceptance"]["comparisons"][0]["structural_validation"] = (
                        "fail"
                    )

                with self.assertRaises(ValueError):
                    validate_comparisons(report, quality, deferrals)

    def test_original_receipts_and_derived_values_are_checked(self):
        data = checked_chunk_sizes(ROOT)
        self.assertEqual(len(data["observations"]), 27)

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            target = root / "evidence/chunk-size-benchmark"
            shutil.copytree(EVIDENCE, target)
            receipt = next(target.glob("original/attempts/*/*/result/timing.json"))
            receipt.write_text("{}")

            with self.assertRaisesRegex(ValueError, "Changed original"):
                checked_chunk_sizes(root)

    @unittest.skipUnless(importlib.util.find_spec("matplotlib"), "Analysis extra")
    def test_plots_summarize_accepted_timings_and_pairs_without_oom_substitution(self):
        from matplotlib import pyplot as plt

        captured = []
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary)
            (output / "tables").mkdir()
            (output / "data").mkdir()
            with mock.patch(
                "spark_llm_summarization.publication.chunk_sizes.save_plot",
                side_effect=lambda figure, *_: captured.append(figure),
            ):
                ChunkSizeAssets(ROOT, output).render()

            payload = json.loads((output / "data/chunk_size_data.json").read_text())
            runtime_axis, speedup_axis = captured[0].axes
            runtime = payload["runtime_series"]
            groups = (runtime[:3], runtime[3:], payload["paired_series"])
            plots = [*runtime_axis.containers, *speedup_axis.containers]
            for plot, rows, count in zip(plots, groups, (5, 4, 4), strict=True):
                line, _, (whiskers,) = plot.lines
                cells = list(zip(*(row["values"] for row in rows), strict=True))
                self.assertEqual(len(cells), count)
                self.assertEqual(list(line.get_ydata()), [median(cell) for cell in cells])
                for segment, cell in zip(whiskers.get_segments(), cells, strict=True):
                    self.assertAlmostEqual(segment[0][1], min(cell))
                    self.assertAlmostEqual(segment[1][1], max(cell))

            for axis in (runtime_axis, speedup_axis):
                lower, upper = axis.get_ylim()
                self.assertTrue(all(
                    lower <= value <= upper
                    for plot in axis.containers
                    for segment in plot.lines[2][0].get_segments()
                    for _, value in segment
                ))

            self.assertEqual(runtime[3]["xValues"], [2, 4, 8, 12])
            baseline = {run["run_id"]: run for run in self.data["observations"]}
            for repetition, series in enumerate(payload["paired_series"], 1):
                for size, ratio in zip(
                    (2048, 4096, 8192, 12288), series["values"], strict=True
                ):
                    prefix = f"r{repetition:03}-balanced-s{size}"
                    expected = (
                        baseline[prefix + "-b1"]["complete_job_seconds"]
                        / baseline[prefix + "-b2"]["complete_job_seconds"]
                    )
                    self.assertAlmostEqual(ratio, expected)

        plt.close(captured[0])
