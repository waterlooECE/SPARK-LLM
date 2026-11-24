"""Publication figures for the audited 500-report partition-count experiment."""

import json
from pathlib import Path

from .style import BRAND_COLORS, POLICY_COLORS, plot_observed_range, save_plot

DATA = "docs/report/data/study-3-ecetesla.json"
FIGURES = ("study-3-runtime", "study-3-placement")
PARTITIONS = (3, 12)
REPETITIONS = (1, 2, 3)
POLICIES = (
    ("A", "Equal count (A)", POLICY_COLORS["equal_count"], "o"),
    ("B", "Token balanced (B)", POLICY_COLORS["token_balanced"], "s"),
)


def _axes_style(axis, grid_axis="y"):
    axis.grid(axis=grid_axis, color=BRAND_COLORS["light_gray"], linewidth=0.7)
    axis.set_axisbelow(True)
    for side in ("top", "right"):
        axis.spines[side].set_visible(False)


class SharedPartitionAssets:
    """Render matched K=3 and K=12 comparisons and observed worker tails."""

    def __init__(self, root: Path, output: Path):
        data = json.loads((root / DATA).read_text())
        self.runs = {
            (run["policy"], run["partitions"], run["repetition"]): run
            for run in data["runs"]
        }
        self.effects = {
            (row["policy"], row["repetition"]): row["percent_time_saved"]
            for row in data["partition_effects"]
        }
        self.placement = {
            (row["partitions"], row["repetition"]): row["percent_time_saved"]
            for row in data["placement"]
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
            self.native_tail(plt)

    def runtime(self, plt):
        figure, axes = plt.subplots(1, 2, figsize=(10.6, 3.65), layout="constrained")
        for position, (policy, label, color, marker) in enumerate(POLICIES):
            times = [
                [
                    self.runs[policy, k, rep]["complete_job_seconds"] / 60
                    for k in PARTITIONS
                ]
                for rep in REPETITIONS
            ]
            effects = [[self.effects[policy, rep]] for rep in REPETITIONS]
            plot_observed_range(
                axes[0],
                PARTITIONS,
                times,
                color=color,
                marker=marker,
                label=label,
            )
            plot_observed_range(
                axes[1],
                [1 - position],
                effects,
                color=color,
                marker=marker,
                line="none",
                horizontal=True,
            )

        axes[0].set(
            title="(a) Complete-job time",
            ylabel="Job time (min)",
            xlabel="Spark partitions (K)",
            xticks=PARTITIONS,
            ylim=(60.5, 68.5),
        )
        axes[0].legend(loc="upper right", frameon=False)
        axes[1].axvline(0, color=BRAND_COLORS["gray"], linestyle="--")
        axes[1].set(
            title="(b) Paired effect of using 12 partitions",
            xlabel="Time saved relative to K = 3 (%)",
            yticks=[0, 1],
            yticklabels=["Token balanced", "Equal count"],
            ylim=(-0.5, 1.5),
            xlim=(-1.35, 4.25),
        )
        _axes_style(axes[0])
        _axes_style(axes[1], grid_axis="x")
        save_plot(figure, self.output, FIGURES[0])

    def native_tail(self, plt):
        figure, axes = plt.subplots(1, 2, figsize=(10.6, 3.65), layout="constrained")
        savings = [[self.placement[k, rep] for k in PARTITIONS] for rep in REPETITIONS]
        plot_observed_range(
            axes[0],
            PARTITIONS,
            savings,
            color=BRAND_COLORS["teal"],
            marker="o",
        )
        axes[0].axhline(0, color=BRAND_COLORS["gray"], linestyle="--")
        axes[0].set(
            title="(a) Time saved by token balancing",
            ylabel="Paired saving relative to A (%)",
            xlabel="Spark partitions (K)",
            xticks=PARTITIONS,
            ylim=(-0.5, 6.6),
        )
        for policy, label, color, marker in POLICIES:
            tails = [
                [
                    self.runs[policy, k, rep]["final_worker_only_seconds"]
                    for k in PARTITIONS
                ]
                for rep in REPETITIONS
            ]
            plot_observed_range(
                axes[1],
                PARTITIONS,
                tails,
                color=color,
                marker=marker,
                label=label,
            )

        axes[1].set(
            title="(b) Gap between the last two worker finishes",
            ylabel="Final-worker-only interval (s)",
            xlabel="Spark partitions (K)",
            xticks=PARTITIONS,
            ylim=(0, 500),
        )
        axes[1].legend(loc="upper right", frameon=False)
        for axis in axes:
            _axes_style(axis)
        save_plot(figure, self.output, FIGURES[1])
