"""Visualize the targeted review of the longest 1.5B benchmark outputs."""

from collections import Counter
import json
from pathlib import Path

from .style import BRAND_COLORS, save_plot

DATA = "docs/report/data/nebula-source-review.json"
FIGURES = ("nebula-source-review",)
SETTINGS = ("s8192-b1", "s30720-b1")
COVERAGE_LEVELS = (
    ("full", "Full", BRAND_COLORS["teal"]),
    ("partial", "Partial", BRAND_COLORS["gold"]),
    ("absent", "Absent", BRAND_COLORS["light_gray"]),
)
CLAIM_LEVELS = (
    ("supported", "Supported", BRAND_COLORS["blue"]),
    ("qualified", "Qualified", BRAND_COLORS["gold"]),
    ("contradicted", "Contradicted", BRAND_COLORS["orange"]),
    ("unresolved", "Unresolved", BRAND_COLORS["light_gray"]),
)


def _plot_counts(axis, reports, metric, categories, limit):
    colors_on_dark = {"full", "supported", "contradicted"}
    counts = [
        Counter(
            value for report in reports for value in report["outputs"][setting][metric]
        )
        for setting in SETTINGS
    ]
    offset = [0, 0]
    for category, label, color in categories:
        values = [count[category] for count in counts]
        bars = axis.barh(
            [1, 0], values, left=offset, height=0.46, color=color, label=label
        )
        text_color = "white" if category in colors_on_dark else "black"
        axis.bar_label(
            bars,
            labels=[str(value) if value > 0 else "" for value in values],
            label_type="center",
            color=text_color,
            fontsize=8,
        )
        offset = [start + width for start, width in zip(offset, values, strict=True)]

    axis.set(
        yticks=[1, 0],
        yticklabels=["8,192 tokens", "30,720 tokens"],
        xlim=(0, limit),
        ylim=(-0.50, 1.65),
    )
    axis.grid(axis="x", color=BRAND_COLORS["light_gray"], linewidth=0.7)
    axis.set_axisbelow(True)
    axis.spines[["top", "right"]].set_visible(False)
    axis.legend(
        loc="lower center",
        bbox_to_anchor=(0.5, -0.36),
        ncols=len(categories),
        frameon=False,
        columnspacing=0.9,
        handlelength=1,
    )


class NebulaSourceReviewAssets:
    """Render coverage and claim-support ratings from the retained ratings."""

    def __init__(self, root: Path, output: Path):
        self.reports = json.loads((root / DATA).read_text())["reports"]
        self.output = output

    def render(self):
        from matplotlib import pyplot as plt

        with (
            plt.style.context("default"),
            plt.rc_context(
                {
                    "font.size": 9.5,
                    "axes.labelsize": 10,
                    "axes.titlesize": 11,
                    "legend.fontsize": 8.5,
                    "svg.hashsalt": "llm-summarization-publication",
                }
            ),
        ):
            figure, (coverage, claims) = plt.subplots(
                1, 2, figsize=(10.6, 3.65), layout="constrained"
            )
            _plot_counts(coverage, self.reports, "coverage", COVERAGE_LEVELS, 42)
            _plot_counts(claims, self.reports, "claim_support", CLAIM_LEVELS, 28)
            coverage.set(
                title="(a) Coverage of preselected findings",
                xlabel="Findings per setting (42)",
                xticks=[0, 10, 20, 30, 42],
            )
            claims.set(
                title="(b) Source support for selected claims",
                xlabel="Claims per setting (28)",
                xticks=[0, 7, 14, 21, 28],
            )
            save_plot(figure, self.output, FIGURES[0])
