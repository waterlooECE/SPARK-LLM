"""Check completeness, work preservation and provenance for the A/B/C review."""

from copy import deepcopy
import importlib.util
import json
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest import mock

from spark_llm_summarization.experiments.compute_review import analyze_compute_policy
from spark_llm_summarization.publication.compute import ComputeAssets


ROOT = Path(__file__).resolve().parents[2]
MODULE = "spark_llm_summarization.experiments.compute_review"


class ComputeReviewTests(unittest.TestCase):
    @unittest.skipUnless(importlib.util.find_spec("matplotlib"), "Analysis extra")
    def test_scatter_legends_do_not_cover_the_nine_completion_tails(self):
        from matplotlib import pyplot as plt

        captured = []
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary)
            (output / "tables").mkdir()
            (output / "data").mkdir()
            renderer = ComputeAssets(ROOT, output)
            with (
                mock.patch(
                    "spark_llm_summarization.publication.compute.save_plot",
                    side_effect=lambda figure, *_: captured.append(figure),
                ),
                mock.patch.object(renderer, "update_register"),
            ):
                renderer.render()

        figure = captured[0]
        figure.canvas.draw()
        for axis in figure.axes:
            self.assertLessEqual(
                axis.get_legend().get_window_extent().y1,
                axis.get_window_extent().y0,
            )

        observed = sorted(
            (int(repetition), float(seconds))
            for collection in figure.axes[1].collections
            for repetition, seconds in collection.get_offsets()
        )
        expected = sorted(
            (run["repetition"], run["final_worker_only_seconds"])
            for run in renderer.load()["observations"]
        )
        self.assertEqual(observed, expected)
        plt.close(figure)

    def test_retained_pairs_include_the_reversed_third_repetition(self):
        analysis = ComputeAssets(ROOT, ROOT).load()
        comparison = next(
            item
            for item in analysis["comparisons"]
            if item["baseline"] == "token-balanced"
        )

        self.assertEqual(
            [item["repetition"] for item in comparison["pairs"]], [1, 2, 3]
        )
        self.assertEqual(
            [item["percent_time_saved"] > 0 for item in comparison["pairs"]],
            [True, True, False],
        )
        self.assertEqual(len(analysis["observations"]), 9)
        self.assertEqual(analysis["required_reruns"], [])

    def test_changed_analysis_cannot_reuse_the_saved_provenance(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            target = root / "evidence/estimated-compute"
            target.mkdir(parents=True)
            for name in ("analysis.json", "analysis-provenance.json"):
                shutil.copyfile(
                    ROOT / "evidence/estimated-compute" / name, target / name
                )
            analysis = json.loads((target / "analysis.json").read_text())
            analysis["observations"][0]["complete_job_seconds"] = 1
            (target / "analysis.json").write_text(json.dumps(analysis))

            with self.assertRaisesRegex(ValueError, "changed or incomplete"):
                ComputeAssets(root, root).load()

    def test_missing_evidence_or_inconclusive_quality_cannot_supply_the_study(self):
        for fault in ("run", "quality"):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as temporary:
                report = dict(
                    runs=[{}] * (8 if fault == "run" else 9), attempts=[{}] * 9
                )
                quality = dict(
                    acceptance=dict(
                        status="inconclusive" if fault == "quality" else "pass",
                        required_comparisons=9,
                    )
                )
                output = Path(temporary) / "review"

                with mock.patch(
                    MODULE + ".checked_inputs", return_value=(report, quality, {})
                ):
                    with self.assertRaisesRegex(ValueError, "nine accepted"):
                        analyze_compute_policy(Path(temporary), output)

                self.assertFalse(output.exists())

    def test_duplicate_repetition_or_changed_generated_work_is_rejected(self):
        retained = ComputeAssets(ROOT, ROOT).load()["observations"]
        for fault in ("repetition", "work"):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as temporary:
                observations = deepcopy(retained)
                if fault == "repetition":
                    observations[-1]["repetition"] = 2
                else:
                    observations[-1]["generated_tokens"] += 1
                runs = [
                    dict(run_id=run["run_id"], result="result") for run in observations
                ]
                report = dict(campaign_id="test", runs=runs, attempts=[{}] * 9)
                quality = dict(
                    campaign_id="test",
                    runs=runs,
                    acceptance=dict(status="pass", required_comparisons=9),
                )
                metrics = dict(driver_phases=dict(partition_assignment={}))
                output = Path(temporary) / "review"

                with (
                    mock.patch(
                        MODULE + ".checked_inputs", return_value=(report, quality, {})
                    ),
                    mock.patch(MODULE + ".run_observation", side_effect=observations),
                    mock.patch(MODULE + ".read_json", return_value=metrics),
                ):
                    with self.assertRaises(ValueError):
                        analyze_compute_policy(Path(temporary), output)

                self.assertFalse(output.exists())


if __name__ == "__main__":
    unittest.main()
