"""Render descriptive trace figures from compact local analysis tables."""

import json
from pathlib import Path
from statistics import median

from ..artifacts import file_sha256
from ..publication.style import BRAND_COLORS, save_plot
from .nebula_trace_analysis import FOCUS_SHAPES

LABELS = {"s2048-b1": "2,048 × 1", "s2048-b15": "2,048 × 15", "s30720-b1": "30,720 × 1"}
COLORS = [BRAND_COLORS[key] for key in ("blue", "orange", "green")]
WIDTHS = (1, 2, 4, 8, 12, 15)


def _style(axis) -> None:
    axis.spines[["top", "right"]].set_visible(False)
    axis.grid(axis="y", color="#e4e4e4", linewidth=0.6)
    axis.set_axisbelow(True)


def _source_length(report: dict, output: Path) -> None:
    import matplotlib.pyplot as plt

    figure, axes = plt.subplots(2, 2, figsize=(10.5, 7.2), layout="constrained")
    for column, model in enumerate(("1.5B", "7B")):
        for condition, color in zip(FOCUS_SHAPES, COLORS):
            rows = sorted(
                (
                    row
                    for row in report["bins"]
                    if row["model"] == model and row["condition_id"] == condition
                ),
                key=lambda row: row["length_bin"],
            )
            x = [row["source_tokens_median"] / 1000 for row in rows]
            for index, key, scale in [
                (0, "report_elapsed_seconds", 1),
                (1, "generated_tokens", 1000),
            ]:
                axis = axes[index, column]
                axis.plot(
                    x,
                    [row[key + "_median"] / scale for row in rows],
                    color=color,
                    marker="o",
                    markersize=3,
                    label=LABELS[condition],
                )
                axis.fill_between(
                    x,
                    [row[key + "_p25"] / scale for row in rows],
                    [row[key + "_p75"] / scale for row in rows],
                    color=color,
                    alpha=0.09,
                )

        axes[0, column].set_title(f"Qwen2.5-{model}", weight="bold")
        axes[0, column].set_ylabel("Report elapsed time (seconds)")
        axes[1, column].set_ylabel("Generated tokens across all calls (thousands)")
        axes[1, column].set_xlabel("Source tokens (thousands)")
        for axis in axes[:, column]:
            _style(axis)
            axis.set_ylim(bottom=0)
        axes[0, column].legend(frameon=False, fontsize=9)

    figure.suptitle(
        "Source length, report latency and generated work", fontsize=14, weight="bold"
    )
    figure.supxlabel(
        "50 reports per source-only rank bin; lines are report medians, bands are report quartiles.\nThree timings collapsed per report. Overlapping report latencies are not job runtime.",
        fontsize=9,
    )
    save_plot(figure, output, "trace-source-length")


def _batching(report: dict, output: Path) -> None:
    import matplotlib.pyplot as plt

    figure, axes = plt.subplots(2, 2, figsize=(10.5, 7.1), layout="constrained")
    positions = list(range(len(WIDTHS)))
    for column, model in enumerate(("1.5B", "7B")):
        selected = {
            width: [
                row
                for row in report["runs"]
                if row["model"] == model and row["condition_id"] == f"s2048-b{width}"
            ]
            for width in WIDTHS
        }
        actual = [
            median(row["mean_chunk_batch_width"] for row in selected[width])
            for width in WIDTHS
        ]
        axes[0, column].plot(
            positions, WIDTHS, color="#999999", linestyle="--", label="Requested"
        )
        axes[0, column].plot(
            positions,
            actual,
            color=BRAND_COLORS["blue"],
            marker="o",
            label="Observed mean",
        )
        for x, y in zip(positions, actual):
            axes[0, column].annotate(
                f"{y:.2f}",
                (x, y),
                xytext=(0, 10 if y == 1 else -14),
                textcoords="offset points",
                ha="center",
                fontsize=8,
            )
        axes[0, column].set_title(f"Qwen2.5-{model}", weight="bold")
        axes[0, column].set_ylabel("Chunk calls per tensor batch")
        axes[0, column].set_ylim(0, 17)
        axes[0, column].legend(frameon=False, fontsize=9)

        chunk = [
            median(row["chunk_generate_seconds"] for row in selected[width]) / 60
            for width in WIDTHS
        ]
        merge = [
            median(row["merge_generate_seconds"] for row in selected[width]) / 60
            for width in WIDTHS
        ]
        axes[1, column].bar(
            positions, chunk, color=BRAND_COLORS["blue"], label="Chunk batches"
        )
        axes[1, column].bar(
            positions,
            merge,
            bottom=chunk,
            color=BRAND_COLORS["gold"],
            label="Scalar merges",
        )
        axes[1, column].set_ylabel("Summed unique model.generate timers (minutes)")
        axes[1, column].set_xlabel("Requested chunk width (2,048-token chunks)")
        axes[1, column].legend(frameon=False, fontsize=9)
        for axis in axes[:, column]:
            axis.set_xticks(positions, WIDTHS)
            _style(axis)

    figure.suptitle(
        "Batch fill and the remaining scalar generation work",
        fontsize=14,
        weight="bold",
    )
    figure.supxlabel(
        "Each shared tensor batch is counted once; bars use condition medians across three timings.\nGeneration timers exclude loading and orchestration; these counters do not prove the cause of the plateau.",
        fontsize=9,
    )
    save_plot(figure, output, "trace-batching")


def render_trace_analysis(report: dict, output: Path) -> None:
    """Save print/vector figures and hashes for the exact rendering inputs."""
    import matplotlib

    matplotlib.use("Agg")
    output.mkdir(parents=True, exist_ok=True)
    (output / "figures").mkdir(exist_ok=True)
    with matplotlib.rc_context({"svg.hashsalt": "spark-nebula-trace-analysis"}):
        _source_length(report, output)
        _batching(report, output)
    files = {
        str(path.relative_to(output)): file_sha256(path)
        for path in (output / "figures").iterdir()
    }
    provenance = dict(
        input_sha256=file_sha256(output / "analysis.json"),
        implementation_sha256=file_sha256(Path(__file__)),
        style_sha256=file_sha256(Path(save_plot.__code__.co_filename)),
        matplotlib_version=matplotlib.__version__,
        figures=files,
    )
    (output / "plot-provenance.json").write_text(
        json.dumps(provenance, indent=2) + "\n"
    )
