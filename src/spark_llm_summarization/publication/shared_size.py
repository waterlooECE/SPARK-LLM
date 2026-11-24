"""Figures for the fixed-resource workload-size and assignment comparison."""

import json
from pathlib import Path

from .style import BRAND_COLORS, POLICY_COLORS, plot_observed_range, save_plot

DATA = "docs/report/data/study-6-ecetesla.json"
FIGURES = ("study-6-runtime", "study-6-overhead")
SIZES = (500, 1000, 1500)
REPETITIONS = (1, 2, 3)
POLICIES = (
    ("A", "Equal count (A)", POLICY_COLORS["equal_count"], "o", "--"),
    ("B", "Token balanced (B)", POLICY_COLORS["token_balanced"], "s", "-"),
)


def _workload_axis(axis):
    axis.set(
        xlabel="Reports",
        xticks=SIZES,
        xticklabels=["500", "1,000", "1,500"],
        xlim=(410, 1590),
    )
    axis.grid(axis="y", color=BRAND_COLORS["light_gray"], linewidth=0.7)
    axis.set_axisbelow(True)
    axis.spines[["top", "right"]].set_visible(False)


class SharedSizeAssets:
    """Plot complete-job time and the measured driver assignment overhead."""

    def __init__(self, root: Path, output: Path):
        data = json.loads((root / DATA).read_text())
        self.runs = {
            (run["policy"], run["document_count"], run["repetition"]): run
            for run in data["runs"]
        }
        self.savings = {
            (pair["document_count"], pair["repetition"]): pair["percent_time_saved"]
            for pair in data["pairs"]
        }
        self.output = output

    def _measurements(self, policy, field, multiplier):
        return [
            [self.runs[policy, size, rep][field] * multiplier for size in SIZES]
            for rep in REPETITIONS
        ]

    def render(self):
        from matplotlib import pyplot as plt

        with (
            plt.style.context("default"),
            plt.rc_context(
                {
                    "font.size": 10,
                    "axes.labelsize": 10.5,
                    "axes.titlesize": 11,
                    "legend.fontsize": 9,
                    "svg.hashsalt": "llm-summarization-publication",
                }
            ),
        ):
            self.runtime(plt)
            self.overhead(plt)

    def runtime(self, plt):
        figure, axes = plt.subplots(1, 2, figsize=(10.6, 3.65), layout="constrained")
        for policy, label, color, marker, line in POLICIES:
            times = self._measurements(policy, "complete_job_seconds", 1 / 60)
            plot_observed_range(
                axes[0],
                SIZES,
                times,
                color=color,
                marker=marker,
                line=line,
                label=label,
            )
        axes[0].set(title="(a) Complete-job time", ylabel="Job time (min)")
        axes[0].legend(loc="upper left", frameon=False)

        savings = [[self.savings[size, rep] for size in SIZES] for rep in REPETITIONS]
        plot_observed_range(axes[1], SIZES, savings, color=BRAND_COLORS["teal"])
        axes[1].axhline(0, color=BRAND_COLORS["gray"], linestyle="--")
        axes[1].set(
            title="(b) Time saved by token balancing",
            ylabel="Paired saving relative to A (%)",
            ylim=(-0.25, None),
        )
        for axis in axes:
            _workload_axis(axis)
        save_plot(figure, self.output, FIGURES[0])

    def overhead(self, plt):
        figure, axes = plt.subplots(1, 2, figsize=(10.6, 3.65), layout="constrained")
        for policy, label, color, marker, line in POLICIES:
            times = self._measurements(policy, "partition_assignment_seconds", 1000)
            plot_observed_range(
                axes[0],
                SIZES,
                times,
                color=color,
                marker=marker,
                line=line,
                label=label,
            )
        axes[0].set(
            title="(a) Full driver assignment phase",
            ylabel="Assignment time (ms)",
            ylim=(0, None),
        )
        axes[0].legend(loc="upper left", frameon=False)

        for field, label, color, marker in (
            (
                "balance_sort_seconds",
                "Sort by source length",
                BRAND_COLORS["green"],
                "o",
            ),
            (
                "balance_greedy_seconds",
                "Greedy assignment",
                BRAND_COLORS["purple"],
                "s",
            ),
        ):
            times = self._measurements("B", field, 1000)
            plot_observed_range(
                axes[1],
                SIZES,
                times,
                color=color,
                marker=marker,
                label=label,
            )
        axes[1].set(
            title="(b) Timed algorithm steps for B",
            ylabel="Step time (ms)",
            ylim=(0, None),
        )
        axes[1].legend(loc="upper left", frameon=False)
        for axis in axes:
            _workload_axis(axis)
        save_plot(figure, self.output, FIGURES[1])
