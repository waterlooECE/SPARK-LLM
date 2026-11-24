"""Publication figures for the audited 500-report scalar scaling experiment."""

import json
from pathlib import Path

from .style import BRAND_COLORS, POLICY_COLORS, save_plot

DATA = "docs/report/data/study-1-ecetesla.json"
FIGURES = ("study-1-scaling", "study-1-placement", "study-1-diagnostics")
PROFILES = ("low", "moderate", "high")
GPU_COUNTS = (1, 2, 3)
POLICIES = (
    ("A", "Equal count (A)", POLICY_COLORS["equal_count"], "o"),
    ("B", "Token balanced (B)", POLICY_COLORS["token_balanced"], "s"),
)


def _series(axis, x, records, *, color, marker, label):
    centers = [record["median"] for record in records]
    axis.errorbar(
        x,
        centers,
        yerr=[
            [
                value - record["minimum"]
                for value, record in zip(centers, records, strict=True)
            ],
            [
                record["maximum"] - value
                for value, record in zip(centers, records, strict=True)
            ],
        ],
        color=color,
        marker=marker,
        label=label,
        linewidth=1.7,
        markersize=5,
        elinewidth=1.1,
        capsize=3,
    )


def _axes_style(axis):
    axis.grid(axis="y", color=BRAND_COLORS["light_gray"], linewidth=0.6)
    axis.set_axisbelow(True)
    for side in ("top", "right"):
        axis.spines[side].set_visible(False)


class SharedScalingAssets:
    """Render the derived figures used by the full report and technical deck."""

    def __init__(self, root: Path, output: Path):
        data = json.loads((root / DATA).read_text())
        self.cells = {
            (cell["profile"], cell["gpu_workers"]): cell for cell in data["cells"]
        }
        self.output = output

    def render(self):
        from matplotlib import pyplot as plt

        with (
            plt.style.context("default"),
            plt.rc_context(
                {
                    "font.size": 10,
                    "svg.hashsalt": "llm-summarization-publication",
                    "axes.labelsize": 10.5,
                    "axes.titlesize": 11,
                    "legend.fontsize": 9.5,
                    "axes.formatter.use_mathtext": True,
                }
            ),
        ):
            self.scaling(plt)
            self.placement(plt)
            self.diagnostics(plt)

    def scaling(self, plt):
        figure, axes = plt.subplots(1, 3, figsize=(10.8, 3.5), sharey=True)
        figure.subplots_adjust(left=0.08, right=0.99, bottom=0.2, top=0.79, wspace=0.13)
        for axis, profile in zip(axes, PROFILES, strict=True):
            axis.plot(
                GPU_COUNTS,
                GPU_COUNTS,
                "--",
                color=BRAND_COLORS["gray"],
                linewidth=1.3,
                label="Ideal linear scaling",
                zorder=0,
            )
            for policy, label, color, marker in POLICIES:
                data = [
                    self.cells[profile, gpu][policy]["speedup"] for gpu in GPU_COUNTS
                ]
                _series(axis, GPU_COUNTS, data, color=color, marker=marker, label=label)
            axis.set(
                title=f"{profile.capitalize()} variability",
                xticks=GPU_COUNTS,
                ylim=(0.86, 3.08),
                yticks=[1, 1.5, 2, 2.5, 3],
            )
            _axes_style(axis)

        axes[0].set_ylabel("Paired speedup")
        figure.supxlabel("GPU workers", y=0.055, fontsize=10.5)
        handles, labels = axes[0].get_legend_handles_labels()
        figure.legend(handles, labels, loc="upper center", ncol=3, frameon=False)
        save_plot(figure, self.output, FIGURES[0])

    def placement(self, plt):
        figure, axis = plt.subplots(figsize=(9, 3.7), layout="constrained")
        axis.axhline(0, color=BRAND_COLORS["gray"], linewidth=1, linestyle="--")
        styles = (("teal", "o"), ("purple", "s"), ("orange", "^"))
        for profile, (name, marker) in zip(PROFILES, styles, strict=True):
            data = [
                self.cells[profile, gpu]["paired_saving_percent"] for gpu in GPU_COUNTS
            ]
            _series(
                axis,
                GPU_COUNTS,
                data,
                color=BRAND_COLORS[name],
                marker=marker,
                label=f"{profile.capitalize()} variability",
            )
        axis.set(
            xlabel="GPU workers",
            ylabel="Complete-job time saved by B (%)",
            xticks=GPU_COUNTS,
            xlim=(0.78, 3.22),
            ylim=(-2.25, 5.5),
            yticks=[-2, 0, 2, 4],
        )
        axis.legend(loc="upper left", frameon=False, ncol=3)
        _axes_style(axis)
        save_plot(figure, self.output, FIGURES[1])

    def diagnostics(self, plt):
        figure, axes = plt.subplots(1, 2, figsize=(10.6, 3.7), layout="constrained")
        for policy, label, color, marker in POLICIES:
            loads = [
                self.cells[profile, 3][policy]["partition_token_max_to_mean"]["median"]
                for profile in PROFILES
            ]
            axes[0].plot(PROFILES, loads, color=color, marker=marker, label=label)
            tails = [
                self.cells["high", gpu][policy]["final_worker_only_seconds"]
                for gpu in (2, 3)
            ]
            _series(axes[1], (2, 3), tails, color=color, marker=marker, label=label)

        axes[0].axhline(1, color=BRAND_COLORS["gray"], linewidth=1, linestyle="--")
        axes[0].set(
            title="(a) Planned partition load",
            xlabel="Source-length variability",
            ylabel="Largest partition / mean (source tokens)",
            ylim=(0.985, 1.33),
            xticks=range(len(PROFILES)),
            xticklabels=[profile.capitalize() for profile in PROFILES],
        )
        axes[1].set(
            title="(b) Native worker tail on the high profile",
            xlabel="GPU workers",
            ylabel="Final-worker-only interval (s)",
            xticks=[2, 3],
            xlim=(1.8, 3.2),
            ylim=(0, None),
        )
        axes[0].legend(loc="upper left", frameon=False)
        for axis in axes:
            _axes_style(axis)
        save_plot(figure, self.output, FIGURES[2])
