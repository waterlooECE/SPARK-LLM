"""Figures for the matched execution-policy comparison on 500 reports."""

import json
from pathlib import Path
from statistics import median

from .style import BRAND_COLORS, plot_observed_range, save_plot

DATA = "docs/report/data/study-5-ecetesla.json"
FIGURES = ("study-5-runtime", "study-5-stages")
MODES = ("document_owned", "independent_chunks")
MODE_LABELS = ("Document-owned", "Independent chunks")
STAGE_SERIES = (
    ("document_owned", "document", "Document tasks", BRAND_COLORS["blue"]),
    ("independent_chunks", "chunks", "Chunk tasks", BRAND_COLORS["teal"]),
    ("independent_chunks", "merges", "Merge tasks", BRAND_COLORS["orange"]),
)


def _grid(axis, direction="y"):
    axis.grid(axis=direction, color=BRAND_COLORS["light_gray"], linewidth=0.7)
    axis.set_axisbelow(True)
    for side in ("top", "right"):
        axis.spines[side].set_visible(False)


class SharedExecutionAssets:
    """Plot job times, matched savings and the native stage measurements."""

    def __init__(self, root: Path, output: Path):
        data = json.loads((root / DATA).read_text())
        self.runs = {(run["mode"], run["repetition"]): run for run in data["runs"]}
        self.pairs = data["pairs"]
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
                    "legend.fontsize": 9,
                    "svg.hashsalt": "llm-summarization-publication",
                }
            ),
        ):
            self.runtime(plt)
            self.stages(plt)

    def runtime(self, plt):
        figure, axes = plt.subplots(1, 2, figsize=(10.6, 3.65), layout="constrained")
        repetitions = [pair["repetition"] for pair in self.pairs]
        times = [
            [self.runs[mode, rep]["complete_job_seconds"] / 60 for mode in MODES]
            for rep in repetitions
        ]
        plot_observed_range(
            axes[0], [0, 1], times, color=BRAND_COLORS["blue"], line="none"
        )
        for position, values in enumerate(zip(*times, strict=True)):
            axes[0].annotate(
                f"{median(values):.2f}",
                (position, median(values)),
                xytext=(8, 0),
                textcoords="offset points",
                va="center",
            )

        axes[0].set(
            title="(a) Complete-job time",
            ylabel="Job time (min)",
            xticks=[0, 1],
            xticklabels=MODE_LABELS,
            xlim=(-0.45, 1.45),
            ylim=(62.35, 63.45),
        )
        savings = [pair["seconds_saved"] for pair in self.pairs]
        bars = axes[1].bar(repetitions, savings, color=BRAND_COLORS["teal"], width=0.55)
        axes[1].bar_label(bars, fmt="%.1f", padding=8)
        axes[1].axhline(
            median(savings),
            color=BRAND_COLORS["gray"],
            linestyle="--",
            label="Paired median",
        )
        axes[1].set(
            title="(b) Time saved by independent chunks",
            xlabel="Matched repetition",
            ylabel="Complete-job time saved (s)",
            xticks=repetitions,
            ylim=(0, 27),
        )
        axes[1].legend(loc="upper right", frameon=False)
        for axis in axes:
            _grid(axis)
        save_plot(figure, self.output, FIGURES[0])

    def stages(self, plt):
        figure, axes = plt.subplots(1, 2, figsize=(10.6, 3.65), layout="constrained")
        for index, (mode, phase, label, color) in enumerate(STAGE_SERIES):
            stages = [
                self.runs[mode, pair["repetition"]]["stages"][phase]
                for pair in self.pairs
            ]
            # Both job medians are repetition 2. Align each policy to its first task.
            example = self.runs[mode, 2]["stages"]
            elapsed = example[phase]["span_seconds"] / 60
            first_launch_ms = min(stage["launch_ms"] for stage in example.values())
            offset = (example[phase]["launch_ms"] - first_launch_ms) / 60_000
            position = 1 if mode == "document_owned" else 0
            axes[0].barh(position, elapsed, left=offset, height=0.45, color=color)
            stage_label = "Merges" if phase == "merges" else label
            axes[0].text(
                offset + elapsed / 2,
                position,
                f"{stage_label}\n{elapsed:.1f} min",
                ha="center",
                va="center",
                color="white",
                fontsize=8.5,
            )
            plot_observed_range(
                axes[1],
                [2 - index],
                [[stage["final_worker_only_seconds"]] for stage in stages],
                color=color,
                line="none",
                horizontal=True,
            )

        axes[0].set(
            title="(a) Native stages in repetition 2",
            xlabel="Minutes since first inference task launched",
            yticks=[1, 0],
            yticklabels=MODE_LABELS,
            xlim=(0, 65),
            ylim=(-0.55, 1.55),
        )
        axes[1].set(
            title="(b) Gap between the last two worker finishes",
            xlabel="Final-worker-only interval (s)",
            yticks=[2, 1, 0],
            yticklabels=[stage[2] for stage in STAGE_SERIES],
            xlim=(0, 125),
            ylim=(-0.55, 2.55),
        )
        for axis in axes:
            _grid(axis, "x")
        save_plot(figure, self.output, FIGURES[1])
