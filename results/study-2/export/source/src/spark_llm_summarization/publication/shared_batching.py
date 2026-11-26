"""Publication figures for the audited 500-report placement and batching experiment."""

import json
from pathlib import Path
from statistics import median

from .style import BRAND_COLORS, POLICY_COLORS, plot_observed_range, save_plot

DATA = "docs/report/data/study-2-ecetesla.json"
FIGURES = ("study-2-batching", "study-2-placement", "study-2-work")
PROFILES = ("low", "high")
WIDTHS = (1, 4)
REPETITIONS = (1, 2, 3)
POLICIES = (
    ("A", "Equal count (A)", POLICY_COLORS["equal_count"], "o"),
    ("B", "Token balanced (B)", POLICY_COLORS["token_balanced"], "s"),
)
SETTINGS = tuple((profile, policy[0]) for profile in PROFILES for policy in POLICIES)
SETTING_LABELS = tuple(
    f"{profile.capitalize()} / {policy}" for profile, policy in SETTINGS
)


def _axis_style(axis, grid_axis="y"):
    axis.grid(axis=grid_axis, color=BRAND_COLORS["light_gray"], linewidth=0.7)
    axis.set_axisbelow(True)
    for side in ("top", "right"):
        axis.spines[side].set_visible(False)


class SharedBatchingAssets:
    """Render the same paired Experiment 2 data for the report and deck."""

    def __init__(self, root: Path, output: Path):
        self.data = json.loads((root / DATA).read_text())
        self.runtime = {
            (run["profile"], run["policy"], run["width"], run["repetition"]): run[
                "complete_job_seconds"
            ]
            / 60
            for run in self.data["runs"]
        }
        self.pairs = {
            (run["profile"], run["policy"], run["repetition"]): run
            for run in self.data["batching"]
        }
        self.savings = {
            (run["profile"], run["width"], run["repetition"]): run["percent_time_saved"]
            for run in self.data["placement"]
        }
        self.interaction = {
            (run["profile"], run["repetition"]): run["change_seconds"]
            for run in self.data["interaction"]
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
            self.batching(plt)
            self.placement(plt)
            self.work(plt)

    def batching(self, plt):
        figure, axes = plt.subplots(1, 2, figsize=(10.6, 3.65), sharey=True)
        figure.subplots_adjust(
            left=0.075, right=0.98, bottom=0.22, top=0.78, wspace=0.13
        )
        for axis, profile in zip(axes, PROFILES, strict=True):
            for policy, label, color, marker in POLICIES:
                series = [
                    [self.runtime[profile, policy, width, rep] for width in WIDTHS]
                    for rep in REPETITIONS
                ]
                plot_observed_range(
                    axis,
                    WIDTHS,
                    series,
                    color=color,
                    marker=marker,
                    label=label,
                )
            axis.set(
                title=f"{profile.capitalize()} variability",
                xticks=WIDTHS,
                xlim=(0.75, 4.25),
                ylim=(32, 70),
            )
            _axis_style(axis)

        axes[0].set_ylabel("Complete-job time (min)")
        figure.supxlabel("Requested chunk batch width", y=0.065, fontsize=10.5)
        handles, labels = axes[0].get_legend_handles_labels()
        figure.legend(handles, labels, loc="upper center", ncol=2, frameon=False)
        save_plot(figure, self.output, FIGURES[0])

    def placement(self, plt):
        figure, axes = plt.subplots(1, 2, figsize=(10.6, 3.65), layout="constrained")
        for profile, color, marker in (
            ("low", BRAND_COLORS["teal"], "o"),
            ("high", BRAND_COLORS["orange"], "^"),
        ):
            series = [
                [self.savings[profile, width, rep] for width in WIDTHS]
                for rep in REPETITIONS
            ]
            plot_observed_range(
                axes[0],
                WIDTHS,
                series,
                color=color,
                marker=marker,
                label=f"{profile.capitalize()} variability",
            )

        axes[0].axhline(0, color=BRAND_COLORS["gray"], linestyle="--")
        axes[0].set(
            title="(a) Relative time saved by B",
            xlabel="Requested chunk batch width",
            ylabel="Complete-job time saved (%)",
            xticks=WIDTHS,
            xlim=(0.75, 4.25),
            ylim=(-1.0, 5.5),
        )
        axes[0].legend(loc="upper right", frameon=False)
        axes[1].axvline(0, color=BRAND_COLORS["gray"], linestyle="--")
        for profile, y, color, marker in (
            ("low", 1, BRAND_COLORS["teal"], "o"),
            ("high", 0, BRAND_COLORS["orange"], "^"),
        ):
            rows = [[self.interaction[profile, rep]] for rep in REPETITIONS]
            plot_observed_range(
                axes[1],
                [y],
                rows,
                color=color,
                marker=marker,
                line="none",
                horizontal=True,
            )

        axes[1].set(
            title="(b) Change in the A-minus-B time gap",
            xlabel="Width four minus width one (s)",
            yticks=[0, 1],
            yticklabels=["High", "Low"],
            ylim=(-0.55, 1.55),
            xlim=(-112, 60),
        )
        _axis_style(axes[0])
        _axis_style(axes[1], grid_axis="x")
        save_plot(figure, self.output, FIGURES[1])

    def work(self, plt):
        figure, axes = plt.subplots(1, 2, figsize=(10.6, 3.65), layout="constrained")
        positions = tuple(range(len(SETTINGS)))
        for name, color, label, marker, offset in (
            ("chunk", BRAND_COLORS["blue"], "Chunk calls", "o", -0.13),
            ("merge", BRAND_COLORS["orange"], "Scalar merges", "s", 0.13),
        ):
            key = f"{name}_generate_seconds_ratio"
            series = [
                [
                    100 * self.pairs[profile, policy, rep][key]
                    for profile, policy in SETTINGS
                ]
                for rep in REPETITIONS
            ]
            plot_observed_range(
                axes[0],
                [position + offset for position in positions],
                series,
                color=color,
                marker=marker,
                line="none",
                label=label,
            )

        axes[0].axhline(100, color=BRAND_COLORS["gray"], linestyle="--")
        axes[0].set(
            title="(a) Summed generation time",
            ylabel="Width four / width one (%)",
            ylim=(40, 116),
            xticks=positions,
            xticklabels=SETTING_LABELS,
        )
        axes[0].legend(loc="upper left", frameon=False, ncol=2)
        changed = [
            median(
                self.pairs[profile, policy, rep]["changed_reports"]
                for rep in REPETITIONS
            )
            for profile, policy in SETTINGS
        ]
        axes[1].bar(
            positions,
            changed,
            color=[
                POLICY_COLORS[k]
                for k in ("equal_count", "token_balanced") * len(PROFILES)
            ],
            width=0.55,
        )
        for position, value in zip(positions, changed, strict=True):
            axes[1].text(position, value + 10, f"{value}", ha="center", fontsize=10)

        axes[1].set(
            title="(b) Final summaries that changed at width four",
            ylabel="Reports with different text out of 500",
            ylim=(0, 500),
            xticks=positions,
            xticklabels=SETTING_LABELS,
        )
        for axis in axes:
            _axis_style(axis)
        save_plot(figure, self.output, FIGURES[2])
