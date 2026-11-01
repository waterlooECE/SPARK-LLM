"""System figures and data for the paper and presentation."""

import hashlib
import json
from pathlib import Path

from .style import REPETITION_COLORS, save_plot
from statistics import median
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

POLICIES = ("equal_count", "token_balanced")
COLORS = {"equal_count": "#0072B2", "token_balanced": "#D55E00"}
LABELS = {"equal_count": "A: equal count", "token_balanced": "B: token balanced"}
REPETITION_MARKERS = ("o", "s", "^")


class SystemAssets:
    """Generate system publication assets from retained local evidence."""

    def __init__(self, root: Path, output: Path):
        self.root = root
        self.report = output
        self.data = output / "data"

    def sha256(self, path):
        return hashlib.sha256(path.read_bytes()).hexdigest()

    def select(self, rows, profile, policy, workers=3, width=1):
        selected = [
            row
            for row in rows
            if row["profile"] == profile
            and row["policy"] == policy
            and (row["gpu_workers"] == workers)
            and (row["partitions"] == 12)
            and (row["chunk_width"] == width)
        ]
        selected.sort(key=lambda row: row["repetition"])

        assert [row["repetition"] for row in selected] == [1, 2, 3]

        return selected

    def source_references(self, rows):
        return [
            {
                key: row[key]
                for key in (
                    "campaign_id",
                    "run_id",
                    "profile",
                    "policy",
                    "gpu_workers",
                    "partitions",
                    "chunk_width",
                    "repetition",
                    "complete_job_seconds",
                )
            }
            for row in rows
        ]

    def save_figure(self, figure, stem):
        save_plot(figure, self.report, stem)

    def scaling(self, rows):
        figure, axes = plt.subplots(1, 3, figsize=(6.5, 3.35), sharey=True)
        figure.subplots_adjust(
            left=0.105, right=0.985, bottom=0.19, top=0.77, wspace=0.12
        )
        records = []

        for axis, profile in zip(axes, ("low", "moderate", "high"), strict=True):
            axis.plot([1, 2, 3], [1, 2, 3], linestyle=":", color="#777777", lw=1.4)

            for policy, offset in zip(POLICIES, (-0.025, 0.025), strict=True):
                baseline = self.select(rows, profile, policy, workers=1)
                medians, lower, upper = ([], [], [])

                for workers in (1, 2, 3):
                    current = self.select(rows, profile, policy, workers=workers)
                    ratios = [
                        one["complete_job_seconds"] / many["complete_job_seconds"]
                        for one, many in zip(baseline, current, strict=True)
                    ]
                    center = median(ratios)
                    medians.append(center)
                    lower.append(center - min(ratios))
                    upper.append(max(ratios) - center)
                    records.append(
                        {
                            "profile": profile,
                            "policy": policy,
                            "gpu_workers": workers,
                            "paired_speedups": ratios,
                            "median": center,
                            "minimum": min(ratios),
                            "maximum": max(ratios),
                            "baseline_runs": self.source_references(baseline),
                            "current_runs": self.source_references(current),
                        }
                    )

                axis.errorbar(
                    [workers + offset for workers in (1, 2, 3)],
                    medians,
                    yerr=[lower, upper],
                    color=COLORS[policy],
                    marker="o" if policy == POLICIES[0] else "s",
                    markersize=4.8,
                    linewidth=1.6,
                    elinewidth=1.0,
                    capsize=2.6,
                    capthick=1.0,
                )

            axis.set(
                title=profile.capitalize(),
                xticks=(1, 2, 3),
                xlim=(0.85, 3.15),
                ylim=(0.9, 3.13),
            )
            axis.set_yticks([1, 1.5, 2, 2.5, 3])
            axis.grid(axis="y", color="#e1e5e9", linewidth=0.6)
            axis.set_axisbelow(True)

        axes[0].set_ylabel("Speedup $T(1)/T(p)$", fontsize=11)
        figure.supxlabel("GPU workers", y=0.035, fontsize=11)
        handles = [
            Line2D(
                [],
                [],
                color=COLORS[policy],
                marker=marker,
                lw=1.6,
                label=LABELS[policy],
            )
            for policy, marker in zip(POLICIES, ("o", "s"), strict=True)
        ]
        handles.append(
            Line2D(
                [], [], color="#777777", linestyle=":", lw=1.4, label="Linear reference"
            )
        )
        figure.legend(
            handles=handles,
            loc="upper center",
            bbox_to_anchor=(0.53, 1.0),
            ncol=3,
            frameon=False,
            fontsize=9.7,
            columnspacing=1.0,
            handlelength=1.8,
        )
        self.save_figure(figure, "strong-scaling")
        return records

    def batching(self, rows):
        figure, axes = plt.subplots(2, 3, figsize=(6.5, 4.45), sharex=True, sharey=True)
        figure.subplots_adjust(
            left=0.13, right=0.985, bottom=0.14, top=0.81, hspace=0.24, wspace=0.12
        )
        records = []

        for row_index, policy in enumerate(POLICIES):
            for column, profile in enumerate(("low", "high", "natural")):
                axis = axes[row_index, column]

                for position, width in enumerate((1, 4)):
                    selected = self.select(rows, profile, policy, width=width)
                    values = [run["complete_job_seconds"] for run in selected]
                    axis.hlines(
                        median(values),
                        position - 0.19,
                        position + 0.19,
                        color="#111111",
                        linewidth=1.6,
                        zorder=2,
                    )

                    for repetition, (value, marker) in enumerate(
                        zip(values, REPETITION_MARKERS, strict=True)
                    ):
                        axis.scatter(
                            position + (repetition - 1) * 0.1,
                            value,
                            s=32,
                            marker=marker,
                            color=REPETITION_COLORS[repetition],
                            edgecolors="white",
                            linewidths=0.45,
                            zorder=3,
                        )

                    records.append(
                        {
                            "profile": profile,
                            "policy": policy,
                            "chunk_width": width,
                            "complete_job_seconds": values,
                            "median": median(values),
                            "source_runs": self.source_references(selected),
                        }
                    )

                axis.set(
                    xticks=(0, 1),
                    xticklabels=("1", "4"),
                    xlim=(-0.43, 1.43),
                    ylim=(235, 525),
                )
                axis.set_yticks([250, 350, 450, 500])
                axis.tick_params(labelbottom=True)
                axis.grid(axis="y", color="#e1e5e9", linewidth=0.6)
                axis.set_axisbelow(True)

                if row_index == 0:
                    axis.set_title(profile.capitalize(), fontsize=12)

        axes[0, 0].set_ylabel(
            "A: equal count\nJob time (s)", fontsize=10.5, color=COLORS[POLICIES[0]]
        )
        axes[1, 0].set_ylabel(
            "B: token balanced\nJob time (s)", fontsize=10.5, color=COLORS[POLICIES[1]]
        )
        figure.supxlabel("Maximum chunk batch width", y=0.035, fontsize=11)
        handles = [
            Line2D(
                [],
                [],
                color=REPETITION_COLORS[index],
                marker=marker,
                linestyle="none",
                markersize=5.5,
                label=f"Run {index + 1}",
            )
            for index, marker in enumerate(REPETITION_MARKERS)
        ]
        handles.append(Line2D([], [], color="#111111", lw=1.6, label="Median"))
        figure.legend(
            handles=handles,
            loc="upper center",
            bbox_to_anchor=(0.55, 0.995),
            ncol=4,
            frameon=False,
            fontsize=10,
            columnspacing=1.25,
            handlelength=1.5,
        )
        self.save_figure(figure, "batching-runtime")
        return records

    def architecture(self):
        figure = plt.figure(figsize=(6.5, 5.4))
        axis = figure.add_axes([0, 0, 1, 1])
        axis.set(xlim=(0, 6.5), ylim=(0, 5.4))
        axis.axis("off")

        def box(x, y, width, height, label, fill="#f3f5f7", size=10.5):
            axis.add_patch(
                FancyBboxPatch(
                    (x, y),
                    width,
                    height,
                    boxstyle="round,pad=0.025",
                    edgecolor="#475569",
                    facecolor=fill,
                    linewidth=0.9,
                )
            )
            axis.text(
                x + width / 2,
                y + height / 2,
                label,
                ha="center",
                va="center",
                fontsize=size,
                linespacing=1.25,
            )

        def arrow(start, end):
            axis.add_patch(
                FancyArrowPatch(
                    start,
                    end,
                    arrowstyle="-|>",
                    mutation_scale=11,
                    linewidth=1.1,
                    color="#475569",
                    shrinkA=2,
                    shrinkB=2,
                )
            )

        axis.text(
            0.15,
            5.25,
            "(a) Main study: complete-document execution",
            fontsize=11,
            weight="bold",
            va="center",
        )
        box(0.15, 4.37, 1.95, 0.73, "Verify and tokenize\nGovReport source")
        box(
            2.275,
            4.37,
            1.95,
            0.73,
            "Create 2,048-token\nsource chunks\nFix merge graph",
        )
        box(
            4.4,
            4.37,
            1.95,
            0.73,
            "A: equal counts\nB: token balanced\nK whole-report partitions",
            fill="#eaf2f8",
            size=10.1,
        )
        arrow((2.1, 4.74), (2.275, 4.74))
        arrow((4.225, 4.74), (4.4, 4.74))
        box(
            0.15,
            3.55,
            6.2,
            0.55,
            "Native Spark dispatch: K partition tasks run on p GPU workers",
        )
        arrow((5.375, 4.37), (5.375, 4.1))
        box(0.15, 2.15, 6.2, 1.05, "", fill="#eaf2f8")
        axis.text(
            3.25,
            3.02,
            "Each GPU: one persistent FP16 model replica",
            ha="center",
            va="center",
            fontsize=10.5,
        )
        box(0.32, 2.37, 1.82, 0.42, "Admit up to\ntwo reports", fill="white", size=10)
        box(2.34, 2.37, 1.82, 0.42, "FIFO chunks\nwidth 1 or 4", fill="white", size=10)
        box(4.36, 2.37, 1.82, 0.42, "Ordered merges\nwidth 1", fill="white", size=10)
        arrow((2.14, 2.58), (2.34, 2.58))
        arrow((4.16, 2.58), (4.36, 2.58))
        axis.text(
            3.25,
            2.24,
            "Finish this window before admitting the next.",
            ha="center",
            va="center",
            fontsize=9.5,
        )
        arrow((3.25, 3.55), (3.25, 3.2))
        box(
            0.15,
            1.55,
            6.2,
            0.38,
            "One final summary per report; retain outputs and traces",
        )
        arrow((3.25, 2.15), (3.25, 1.93))
        axis.plot([0.15, 6.35], [1.34, 1.34], color="#b8c2cc", linewidth=0.8)
        axis.text(
            0.15,
            1.13,
            "(b) Separate scalar comparison: independent chunks",
            fontsize=11,
            weight="bold",
            va="center",
        )
        box(
            0.15,
            0.25,
            1.95,
            0.68,
            "Round-robin chunks\nto K partitions",
            fill="#fff2e6",
        )
        box(
            2.275,
            0.25,
            1.95,
            0.68,
            "Global chunk barrier\nRegroup by report",
            fill="#fff2e6",
        )
        box(
            4.4,
            0.25,
            1.95,
            0.68,
            "Restore source order\nToken-balanced merges\nOne summary per report",
            fill="#fff2e6",
            size=10.1,
        )
        arrow((2.1, 0.59), (2.275, 0.59))
        arrow((4.225, 0.59), (4.4, 0.59))
        axis.text(
            3.25,
            0.08,
            "Same source chunks and ordered merge graph; width one only.",
            ha="center",
            va="center",
            fontsize=9.5,
        )
        self.save_figure(figure, "architecture")

    def render(self):
        source = self.root / "evidence/full-study/study.json"
        rows = json.loads(source.read_text())["observations"]

        assert (
            rows
            == json.loads(
                (self.root / "docs/report/data/completed-study.json").read_text()
            )["observations"]
        )

        plt.rcParams.update(
            {
                "font.family": "DejaVu Sans",
                "font.size": 10.5,
                "axes.titlesize": 12,
                "axes.spines.top": False,
                "axes.spines.right": False,
                "axes.linewidth": 0.75,
                "xtick.labelsize": 10.5,
                "ytick.labelsize": 10.5,
                "pdf.fonttype": 42,
                "svg.fonttype": "none",
                "svg.hashsalt": "spark-llm-clarity",
            }
        )
        self.architecture()
        record = {
            "original_source": str(source.relative_to(self.root)),
            "source_sha256": self.sha256(source),
            "scaling_formula": "T(1)/T(p), same profile/policy/repetition; K=12 and scalar chunks",
            "scaling": self.scaling(rows),
            "batching": self.batching(rows),
            "batching_formula": "Raw complete_job_seconds; condition median across three retained repetitions",
            "horizontal_offsets": "Display separation only; no additional worker counts, widths or runs",
        }
        (self.data / "figure_data.json").write_text(json.dumps(record, indent=2) + "\n")
        print(
            "Redrew architecture, scaling and batching figures from unchanged evidence"
        )
