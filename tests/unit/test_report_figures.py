"""Compare publication values with independently retained scalar CSV records."""

import csv
import importlib.util
import json
from pathlib import Path
import unittest
from unittest import mock


@unittest.skipUnless(
    importlib.util.find_spec("matplotlib"), "Install the analysis extra"
)
class ReportFigureTests(unittest.TestCase):
    def test_shuffled_records_preserve_paired_effects_tails_and_repetition_colours(
        self,
    ):
        from matplotlib.collections import PathCollection
        from spark_llm_summarization.publication.study import StudyAssets, PROFILES

        root = Path(__file__).resolve().parents[2]
        rows = json.loads((root / "docs/report/data/completed-study.json").read_text())[
            "observations"
        ]
        rows.reverse()
        with (root / "evidence/length-scaling/paired-comparisons.csv").open() as stream:
            effects = list(csv.DictReader(stream))

        with (root / "evidence/length-scaling/runs.csv").open() as stream:
            runs = list(csv.DictReader(stream))

        def select(profile, policy, workers, partitions=12):
            return sorted(
                [
                    row
                    for row in rows
                    if row["profile"] == profile
                    and row["policy"] == policy
                    and row["gpu_workers"] == workers
                    and row["partitions"] == partitions
                    and row["chunk_width"] == 1
                ],
                key=lambda row: row["repetition"],
            )

        plotted = {}

        def capture(figure, name):
            plotted[name] = figure

        renderer = StudyAssets(root, root)
        with mock.patch.object(renderer, "save_figure", capture):
            renderer.policy_effects(select)
            renderer.tails_and_granularity(select)

        for profile, axis in zip(PROFILES, plotted["policy-effects"].axes):
            points = [
                series
                for series in axis.collections
                if isinstance(series, PathCollection)
            ]
            expected = [
                float(row["percent_time_saved"])
                for row in effects
                if row["profile"] == profile
            ]
            self.assertEqual(len(points), len(expected))
            for series, value in zip(points, expected):
                self.assertAlmostEqual(
                    float(series.get_offsets()[0][1]), value, places=10
                )

            colours = {tuple(series.get_facecolors()[0]) for series in points[:3]}
            self.assertEqual(len(colours), 3)

        for policy, line in zip(
            ("equal_count", "token_balanced"),
            plotted["tails-and-granularity"].axes[0].lines,
        ):
            expected = [
                float(row["final_worker_only_seconds"])
                for row in runs
                if row["profile"] == "high"
                and row["policy"] == policy
                and int(row["gpu_workers"]) == 3
            ]
            self.assertEqual(list(line.get_ydata()), expected)

        from matplotlib import pyplot as plt

        for figure in plotted.values():
            plt.close(figure)
