"""Figures for the shared campaign's paired weak-scaling measurements."""

import json
from pathlib import Path

from .style import BRAND_COLORS, POLICY_COLORS, plot_observed_range, save_plot

DATA = "docs/report/data/study-7-ecetesla.json"
FIGURES = ("study-7-runtime", "study-7-throughput")
WORKERS = (1, 2, 3)
REPETITIONS = (1, 2, 3)
POLICIES = (
    ("A", "Equal count (A)", POLICY_COLORS["equal_count"], "o", "--"),
    ("B", "Token balanced (B)", POLICY_COLORS["token_balanced"], "s", "-"),
)


def _scale_axis(axis):
    axis.set(
        xlabel="GPUs / reports",
        xticks=WORKERS,
        xticklabels=["1 / 500", "2 / 1,000", "3 / 1,500"],
        xlim=(0.85, 3.15),
    )
    axis.grid(axis="y", color=BRAND_COLORS["light_gray"], linewidth=0.7)
    axis.set_axisbelow(True)
    axis.spines[["top", "right"]].set_visible(False)


class SharedWeakAssets:
    """Plot scaling in both elapsed time and useful report throughput."""

    def __init__(self, root: Path, output: Path):
        data = json.loads((root / DATA).read_text())
        self.runs = {
            (run["policy"], run["gpu_workers"], run["repetition"]): run
            for run in data["runs"]
        }
        self.weak = {
            (row["policy"], row["gpu_workers"], row["repetition"]): row
            for row in data["weak"]
        }
        self.output = output

    def _plot(self, axis, rows, field, multiplier=1):
        for policy, label, color, marker, line in POLICIES:
            values = [
                [rows[policy, p, rep][field] * multiplier for p in WORKERS]
                for rep in REPETITIONS
            ]
            plot_observed_range(
                axis,
                WORKERS,
                values,
                color=color,
                marker=marker,
                line=line,
                label=label,
            )
        _scale_axis(axis)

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
            self.throughput(plt)

    def runtime(self, plt):
        figure, axes = plt.subplots(1, 2, figsize=(10.6, 3.65), layout="constrained")
        self._plot(axes[0], self.runs, "complete_job_seconds", 1 / 60)
        axes[0].set(title="(a) Complete-job time", ylabel="Job time (min)")
        axes[0].legend(loc="upper left", frameon=False)

        self._plot(axes[1], self.weak, "time_efficiency", 100)
        axes[1].axhline(100, color=BRAND_COLORS["gray"], linestyle=":")
        axes[1].set(
            title="(b) Weak time efficiency",
            ylabel="Same-policy one-GPU time / job time (%)",
            ylim=(91, 105),
        )
        save_plot(figure, self.output, FIGURES[0])

    def throughput(self, plt):
        figure, axes = plt.subplots(1, 2, figsize=(10.6, 3.65), layout="constrained")
        self._plot(axes[0], self.weak, "throughput_reports_per_hour")
        axes[0].set(
            title="(a) Total throughput",
            ylabel="Reports per hour",
        )
        axes[0].legend(loc="upper left", frameon=False)

        self._plot(axes[1], self.weak, "throughput_reports_per_gpu_hour")
        axes[1].set(
            title="(b) Throughput per allocated GPU",
            ylabel="Reports per allocated GPU-hour",
        )
        save_plot(figure, self.output, FIGURES[1])
