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

    def test_comparison_views_keep_all_run_and_source_observations(self):
        import tempfile
        from matplotlib import pyplot as plt
        from matplotlib.collections import LineCollection, PathCollection
        from spark_llm_summarization.publication.comparisons import ComparisonAssets
        from spark_llm_summarization.publication.inputs import PublicationInputs

        root = Path(__file__).resolve().parents[2]
        captured = []
        source_figures = []
        quality_figures = []

        def capture(figure, name):
            if name == "all-run-variation":
                captured.extend(figure.axes)
            if name == "source-lengths":
                source_figures.append(figure)
            elif name == "quality-distributions":
                quality_figures.append(figure)
            else:
                plt.close(figure)

        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary)
            (output / "data").mkdir()
            renderer = ComparisonAssets(root, output)
            with plt.rc_context(), mock.patch.object(renderer, "save", capture):
                renderer.render()
            comparison_data = json.loads(
                (output / "data/comparison_data.json").read_text()
            )

        count = 0
        for axis, identifier in zip(captured, ("N04", "N05"), strict=True):
            lower, upper = axis.get_xlim()
            for series in (
                item for item in axis.collections if isinstance(item, PathCollection)
            ):
                points = series.get_offsets()
                for value, _ in points:
                    self.assertGreaterEqual(value, lower)
                    self.assertLessEqual(value, upper)
                count += len(points)

            ranges = [
                item.get_segments()[0]
                for item in axis.collections if isinstance(item, LineCollection)
            ]
            repetitions = comparison_data["charts"][identifier]["series"]
            for segment, values in zip(
                ranges, zip(*(row["values"] for row in repetitions), strict=True),
                strict=True,
            ):
                self.assertAlmostEqual(segment[0][0], min(values))
                self.assertAlmostEqual(segment[1][0], max(values))

        self.assertEqual(count, 84)

        figure = source_figures[0]
        figure.canvas.draw()
        axis = figure.axes[0]
        self.assertLessEqual(
            axis.get_legend().get_window_extent().y1, axis.get_window_extent().y0
        )
        inputs = PublicationInputs(root)
        manifests = comparison_data["charts"]["N06"]["manifests"]
        self.assertEqual(len({line.get_color() for line in axis.lines}), 4)

        for line in axis.lines:
            self.assertEqual(line.get_linestyle(), "-")
            source = manifests[line.get_label().lower()]
            manifest = inputs.member(source["archive"], source["member"])
            lengths = sorted(
                document["source_token_count"] / 1000
                for document in manifest["documents"]
            )
            self.assertEqual(list(line.get_xdata()[1::2]), lengths)
            self.assertEqual(
                list(line.get_ydata()[2::2]), [n / 48 for n in range(1, 49)]
            )

        plt.close(figure)

        for figure in quality_figures:
            figure.canvas.draw()
            for axis in figure.axes:
                legend = axis.get_legend()
                if legend is not None:
                    self.assertFalse(
                        legend.get_window_extent().overlaps(axis.get_window_extent())
                    )

                for line in axis.lines:
                    if line.get_label() in {"A", "B"}:
                        self.assertEqual(line.get_linestyle(), "-")
                        self.assertEqual(len(line.get_xdata()[1::2]), 48)

            plt.close(figure)
