"""Figures for the replicated natural-workload batching comparison."""

import json
from pathlib import Path
from statistics import median

from .style import BRAND_COLORS, POLICY_COLORS, plot_observed_range, save_plot

DATA = "docs/report/data/study-4-ecetesla.json"
FIGURES = ("study-4-batching", "study-4-placement-output")
WIDTHS = (1, 4)
REPETITIONS = (1, 2, 3)
POLICIES = (
    ("A", "Equal count (A)", POLICY_COLORS["equal_count"], "o"),
    ("B", "Token balanced (B)", POLICY_COLORS["token_balanced"], "s"),
)


def _grid(axis, direction="y"):
    axis.grid(axis=direction, color=BRAND_COLORS["light_gray"], linewidth=0.7)
    axis.set_axisbelow(True)
    for side in ("top", "right"):
        axis.spines[side].set_visible(False)


class SharedNaturalAssets:
    """Plot accepted job times, paired effects and changed summaries."""

    def __init__(self, root: Path, output: Path):
        data = json.loads((root / DATA).read_text())
        self.runs = {
            (row["policy"], row["width"], row["repetition"]): row
            for row in data["runs"]
        }
        self.batching = {
            (row["policy"], row["repetition"]): row for row in data["batching"]
        }
        self.placement = {
            (row["width"], row["repetition"]): row for row in data["placement"]
        }
        self.output = output

    def render(self):
        from matplotlib import pyplot as plt

        with (
            plt.style.context("default"),
            plt.rc_context(
                {
                    "font.size": 10,
                    "axes.labelsize": 10.5,
                    "axes.titlesize": 11,
                    "legend.fontsize": 9.5,
                    "svg.hashsalt": "llm-summarization-publication",
                }
            ),
        ):
            self.runtime(plt)
            self.placement_and_text(plt)

    def runtime(self, plt):
        figure, axes = plt.subplots(1, 2, figsize=(10.6, 3.65), layout="constrained")
        for index, (policy, label, color, marker) in enumerate(POLICIES):
            times = [
                [
                    self.runs[policy, width, rep]["complete_job_seconds"] / 60
                    for width in WIDTHS
                ]
                for rep in REPETITIONS
            ]
            plot_observed_range(
                axes[0], WIDTHS, times, color=color, marker=marker, label=label
            )
            speedups = [[self.batching[policy, rep]["speedup"]] for rep in REPETITIONS]
            plot_observed_range(
                axes[1],
                [1 - index],
                speedups,
                color=color,
                marker=marker,
                line="none",
                horizontal=True,
            )

        axes[0].set(
            title="(a) Complete-job time",
            ylabel="Job time (min)",
            xlabel="Maximum chunk batch width",
            xticks=WIDTHS,
            ylim=(34, 71),
        )
        axes[0].legend(loc="upper right", frameon=False)
        axes[1].set(
            title="(b) Paired speedup at width four",
            xlabel="Width-one time / width-four time",
            yticks=[0, 1],
            yticklabels=["Token balanced", "Equal count"],
            xlim=(0.95, 1.75),
            ylim=(-0.5, 1.5),
        )
        axes[1].axvline(1, color=BRAND_COLORS["gray"], linestyle="--")
        _grid(axes[0])
        _grid(axes[1], "x")
        save_plot(figure, self.output, FIGURES[0])

    def placement_and_text(self, plt):
        figure, axes = plt.subplots(1, 2, figsize=(10.6, 3.65), layout="constrained")
        savings = [
            [self.placement[width, rep]["percent_time_saved"] for width in WIDTHS]
            for rep in REPETITIONS
        ]
        plot_observed_range(axes[0], WIDTHS, savings, color=BRAND_COLORS["teal"])
        axes[0].axhline(0, color=BRAND_COLORS["gray"], linestyle="--")
        axes[0].set(
            title="(a) Time saved by token balancing",
            ylabel="Paired saving relative to A (%)",
            xlabel="Maximum chunk batch width",
            xticks=WIDTHS,
            ylim=(-1.45, 2.05),
        )
        _grid(axes[0])

        counts = [
            median(self.batching[policy, rep]["changed_reports"] for rep in REPETITIONS)
            for policy, *_ in POLICIES
        ] + [
            median(self.placement[width, rep]["changed_reports"] for rep in REPETITIONS)
            for width in WIDTHS
        ]
        bars = axes[1].barh(
            [3, 2, 1, 0],
            counts,
            height=0.58,
            color=[
                POLICY_COLORS["equal_count"],
                POLICY_COLORS["token_balanced"],
                BRAND_COLORS["teal"],
                BRAND_COLORS["teal"],
            ],
        )
        axes[1].bar_label(bars, padding=4)
        axes[1].set(
            title="(b) Changes in final text",
            xlabel="Changed summaries / 500",
            yticks=[3, 2, 1, 0],
            yticklabels=[
                "Width 1 → 4 (A)",
                "Width 1 → 4 (B)",
                "A → B (width 1)",
                "A → B (width 4)",
            ],
            xlim=(0, 500),
        )
        _grid(axes[1], "x")
        save_plot(figure, self.output, FIGURES[1])
