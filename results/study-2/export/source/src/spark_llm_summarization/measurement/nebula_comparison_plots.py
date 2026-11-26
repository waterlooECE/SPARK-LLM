"""Render local comparison previews from checked complete-cohort measurements."""

import hashlib
import json
from pathlib import Path

from ..publication.nebula import SHAPES


def render_comparison(report: dict, output: Path) -> None:
    """Keep missing 7B measurements visibly absent and show all retained timings."""
    import matplotlib.pyplot as plt

    figure, axes = plt.subplots(2, 2, figsize=(12.5, 7.8), layout="constrained")
    conditions = [f"s{size}-b{width}" for size, width in SHAPES]
    labels = [f"{size / 1024:g}k×{width}" for size, width in SHAPES]
    panels = (
        ("paired_speedup", "Own-model paired job speedup"),
        ("complete_job_seconds", "Complete-job time (seconds)"),
        ("generated_tokens", "Generated tokens across 500 reports"),
        ("reserved_gib", "Peak reserved GPU memory (GiB)"),
    )
    for axis, (field, title) in zip(axes.flat, panels, strict=True):
        for label, color in (("1.5B", "#003599"), ("7B", "#D93F00")):
            for repetition in (1, 2, 3):
                rows = [
                    row
                    for row in report["runs"]
                    if row["model"] == label and row["repetition"] == repetition
                ]
                if not rows:
                    continue

                indexed = {row["condition_id"]: row for row in rows}
                offset = (repetition - 2) * 0.09
                axis.scatter(
                    [index + offset for index in range(len(conditions))],
                    [indexed[condition][field] for condition in conditions],
                    color=color,
                    marker=("o", "s", "^")[repetition - 1],
                    s=22,
                    label=f"{label} R{repetition}",
                )
        axis.set(title=title, xticks=range(len(labels)), xticklabels=labels)
        axis.tick_params(axis="x", rotation=45, labelsize=8)
        axis.grid(axis="y", alpha=0.2)

    heading = "Matched 1,024-token input-shape cohorts"
    if report["state"] != "comparison_ready":
        heading += ": 1.5B only; completed 7B analysis pending"
    figure.suptitle(heading, fontsize=13)
    axes[0, 0].legend(fontsize=8)
    figure.supxlabel(
        "Source limit (k = 1,024 tokens) × requested chunk width; "
        "repeated timings reuse the same reports and do not establish quality equivalence",
        fontsize=9,
    )
    for extension in ("png", "svg"):
        figure.savefig(output / f"comparison-preview.{extension}", dpi=160)
    plt.close(figure)

    (output / "plot-provenance.json").write_text(
        json.dumps(
            dict(
                input_sha256=hashlib.sha256(
                    (output / "comparison.json").read_bytes()
                ).hexdigest(),
                plot_source_sha256=hashlib.sha256(
                    Path(__file__).read_bytes()
                ).hexdigest(),
                measured_models=report["measured_models"],
            ),
            indent=2,
        )
        + "\n"
    )
