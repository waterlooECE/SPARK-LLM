"""Publication figures for estimated-compute placement on 500 reports."""

import json
from pathlib import Path
from statistics import median

from .style import BRAND_COLORS, POLICY_COLORS, plot_observed_range, save_plot

DATA = "docs/report/data/study-8-ecetesla.json"
FIGURES = ("study-8-runtime", "study-8-balance")
REPETITIONS = (1, 2, 3)
POLICIES = (
    ("A", "Equal count (A)", POLICY_COLORS["equal_count"], "o"),
    ("B", "Token balanced (B)", POLICY_COLORS["token_balanced"], "s"),
    ("C", "Estimated compute (C)", BRAND_COLORS["green"], "D"),
)


def _grid(axis, direction="y"):
    axis.grid(axis=direction, color=BRAND_COLORS["light_gray"], linewidth=0.7)
    axis.set_axisbelow(True)
    axis.spines[["top", "right"]].set_visible(False)


class SharedComputeAssets:
    """Show whole-job effects and native Spark task and worker measurements."""

    def __init__(self, root: Path, output: Path):
        data = json.loads((root / DATA).read_text())
        self.runs = {(run["policy"], run["repetition"]): run for run in data["runs"]}
        policy_by_run = {run["run_id"]: run["policy"] for run in data["runs"]}
        self.savings = {
            (row["baseline"], policy_by_run[row["candidate"]], row["repetition"]): row[
                "percent_time_saved"
            ]
            for row in data["pairs"]
        }
        self.output = output

    def _plot_policy_range(self, axis, field, precision, scale=1):
        for index, (policy, _, color, marker) in enumerate(POLICIES):
            values = [self.runs[policy, rep][field] * scale for rep in REPETITIONS]
            plot_observed_range(
                axis,
                [index],
                [[value] for value in values],
                color=color,
                marker=marker,
                line="none",
            )
            center = median(values)
            axis.annotate(
                f"{center:{precision}}",
                (index, center),
                xytext=(8, 0),
                textcoords="offset points",
                va="center",
            )

        axis.set(
            xticks=range(len(POLICIES)),
            xticklabels=[label for _, label, _, _ in POLICIES],
            xlim=(-0.55, 2.55),
        )
        _grid(axis)

    def render(self):
        from matplotlib import pyplot as plt

        with (
            plt.style.context("default"),
            plt.rc_context(
                {
                    "font.size": 9.75,
                    "axes.labelsize": 10.5,
                    "axes.titlesize": 11,
                    "svg.hashsalt": "llm-summarization-publication",
                }
            ),
        ):
            self.runtime(plt)
            self.balance(plt)

    def runtime(self, plt):
        figure, axes = plt.subplots(1, 2, figsize=(10.6, 3.65), layout="constrained")
        self._plot_policy_range(axes[0], "complete_job_seconds", ".2f", 1 / 60)
        axes[0].set(
            title="(a) Complete-job time",
            ylabel="Job time (min)",
            ylim=(61.7, 66.5),
        )

        comparisons = (("A", "B"), ("A", "C"), ("B", "C"))
        colors = {policy: color for policy, _, color, _ in POLICIES}
        for index, (baseline, candidate) in enumerate(comparisons):
            values = [[self.savings[baseline, candidate, rep]] for rep in REPETITIONS]
            plot_observed_range(
                axes[1],
                [2 - index],
                values,
                color=colors[candidate],
                line="none",
                horizontal=True,
            )
        axes[1].axvline(0, color=BRAND_COLORS["gray"], linestyle=":")
        axes[1].set(
            title="(b) Paired time saving",
            xlabel="Time saved relative to baseline (%)",
            yticks=[2, 1, 0],
            yticklabels=["B vs A", "C vs A", "C vs B"],
            xlim=(-0.65, 6.2),
            ylim=(-0.55, 2.55),
        )
        _grid(axes[1], "x")
        save_plot(figure, self.output, FIGURES[0])

    def balance(self, plt):
        figure, axes = plt.subplots(1, 2, figsize=(10.6, 3.65), layout="constrained")
        panels = (
            (
                "task_duration_max_to_median",
                "(a) Variation in partition-task durations",
                "Longest task / median task",
                (0.99, 1.30),
                ".3f",
            ),
            (
                "final_worker_only_seconds",
                "(b) Gap between the last two worker finishes",
                "Final-worker-only interval (s)",
                (0, 330),
                ".0f",
            ),
        )
        for axis, (field, title, units, limits, precision) in zip(
            axes, panels, strict=True
        ):
            self._plot_policy_range(axis, field, precision)
            axis.set(title=title, ylabel=units, ylim=limits)
        axes[0].axhline(1, color=BRAND_COLORS["gray"], linestyle=":")
        save_plot(figure, self.output, FIGURES[1])
