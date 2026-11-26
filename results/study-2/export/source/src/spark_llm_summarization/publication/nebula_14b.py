"""Three-model comparisons from checksum-bound accepted runs."""

import json
from pathlib import Path
from statistics import median

from ..artifacts import file_sha256
from .model_comparison import CAMPAIGNS, COLORS, MODELS
from .nebula import WIDTHS
from .style import save_plot


EVIDENCE = "evidence/nebula-14b-comparison-run33"
SOURCE = f"{EVIDENCE}/comparison.json"
SOURCE_RECEIPT = f"{EVIDENCE}/manifest.json"
DATA = "docs/report/data/nebula_14b_data.json"
TWO_SWEEPS_FIGURE = "nebula-two-sweeps"
MODELS = (*MODELS, "14B")
COLORS = {**COLORS, "14B": "#00765B"}
DEFINITIONS = {
    "P01": ("complete_job_seconds", "Complete-job time", "Hours", 3600),
    "P02": ("paired_speedup", "Within-model speedup", "Baseline / candidate", 1),
    "P03": ("generated_tokens", "Generated work", "Million tokens", 1_000_000),
    "P04": ("reserved_gib", "Peak reserved GPU memory", "GiB", 1),
    "P05": ("rouge_l_f1", "Reference overlap", "ROUGE-L F1", 1),
    "P06": ("final_cap_hits", "Final calls reaching the output cap", "Percent", 5),
}
PANELS = {
    "nebula-14b-performance": ("P01", "P02"),
    "nebula-14b-work-memory": ("P03", "P04"),
    "nebula-14b-output": ("P05", "P06"),
}


def checked_snapshot(root):
    receipt = json.loads((root / SOURCE_RECEIPT).read_bytes())
    if file_sha256(root / SOURCE) != receipt["comparison_sha256"]:
        raise ValueError("The compact 14B comparison changed")

    report = json.loads((root / SOURCE).read_bytes())
    if (
        file_sha256(root / "evidence/nebula-model-comparison/manifest.json")
        != report["retained_manifest_sha256"]
    ):
        raise ValueError("The earlier Nebula comparison changed")

    transfer = report["transfer"]
    completion_hashes = (
        "final_audit_sha256",
        "final_analysis_receipt_sha256",
        "final_quality_report_sha256",
    )
    if any(transfer[name] != receipt[name] for name in completion_hashes):
        raise ValueError("The matched comparison differs from its completion evidence")

    quality = report["quality"]
    if (
        quality["structural_validation"] != "pass"
        or quality["required_comparisons"] != 45
        or quality["assessed_comparisons"] != 45
        or quality["full_preservation_verdict"] not in {"pass", "inconclusive"}
    ):
        raise ValueError(
            "The final comparison requires all 45 structural output checks"
        )

    rows = report["runs"]
    keys = {(row["model"], row["condition_id"], row["repetition"]) for row in rows}
    all_14b_runs = {row["run_id"] for row in rows if row["model"] == "14B"}
    if len(keys) != len(rows) or len(rows) != 99 or len(all_14b_runs) != 33:
        raise ValueError("The comparison requires 99 distinct runs, with 33 for 14B")

    if all_14b_runs != set(transfer["accepted_run_ids"]):
        raise ValueError("The 14B series does not match the accepted run inventory")

    matched_conditions = set(report["conditions"]["14B"])
    if set(report["conditions"]) != set(MODELS) or len(matched_conditions) != 11:
        raise ValueError(
            "The comparison requires eleven shapes across all three models"
        )

    for model, conditions in report["conditions"].items():
        if set(conditions) != matched_conditions:
            raise ValueError(f"The shape inventory differs for {model}")

        for condition, summary in conditions.items():
            selected = [
                row
                for row in rows
                if row["model"] == model and row["condition_id"] == condition
            ]
            repetitions = sorted(row["repetition"] for row in selected)
            if repetitions != summary["repetitions"] or repetitions != [1, 2, 3]:
                raise ValueError(
                    f"Repetition inventory differs for {model} {condition}"
                )

            if len(selected) != summary["n"]:
                raise ValueError(f"Sample size differs for {model} {condition}")

            for field, _, _, _ in DEFINITIONS.values():
                values = [row[field] for row in selected]
                expected = dict(median=median(values), min=min(values), max=max(values))
                if summary[field] != expected:
                    raise ValueError(
                        f"Incorrect {field} summary for {model} {condition}"
                    )

    return report


def snapshot_charts(report):
    """Provide median series and keep the ranges and n available to renderers."""
    campaigns = {**CAMPAIGNS, "14B": report["campaign_id"]}
    sources = [
        dict(campaign_id=campaigns[row["model"]], run_id=row["run_id"])
        for row in report["runs"]
    ]

    charts = {}
    for key, (field, title, units, divisor) in DEFINITIONS.items():
        series = []
        for model in MODELS:
            for arm in ("batch", "scalar"):
                condition_ids = [
                    f"s2048-b{width}" if arm == "batch" else f"s{2048 * width}-b1"
                    for width in WIDTHS
                ]
                conditions = [report["conditions"][model][c] for c in condition_ids]
                series.append(
                    dict(
                        name=f"{model} {arm}",
                        model=model,
                        arm=arm,
                        xValues=list(WIDTHS),
                        values=[row[field]["median"] / divisor for row in conditions],
                        low=[row[field]["min"] / divisor for row in conditions],
                        high=[row[field]["max"] / divisor for row in conditions],
                        repetitions=[row["n"] for row in conditions],
                    )
                )
        charts[key] = dict(title=title, units=units, series=series, source_runs=sources)

    return charts


def snapshot_table(report: dict) -> list[list[str]]:
    """Use matched endpoints and the same statistic for each model."""
    table = [
        ["Model", "Input × width", "Time (s)", "Speedup", "Generated", "GiB", "Cap"]
    ]
    for model in MODELS:
        for condition, label in (
            ("s2048-b1", "2,048 × 1"),
            ("s2048-b15", "2,048 × 15"),
            ("s30720-b1", "30,720 × 1"),
        ):
            data = report["conditions"][model][condition]
            table.append(
                [
                    model,
                    label,
                    f"{data['complete_job_seconds']['median']:,.0f}",
                    f"{data['paired_speedup']['median']:.2f}×",
                    f"{data['generated_tokens']['median']:,.0f}",
                    f"{data['reserved_gib']['median']:.2f}",
                    f"{data['final_cap_hits']['median']:.0f}/500",
                ]
            )
    return table


def _render_two_sweeps(report: dict, output: Path) -> None:
    """Render the human report's separate batching and scalar chunk sweeps."""
    import matplotlib as mpl
    from matplotlib import pyplot as plt

    settings = {
        **mpl.rcParamsDefault,
        "axes.titlesize": 11,
        "pdf.fonttype": 42,
        "svg.hashsalt": "llm-summarization-publication",
    }
    with mpl.rc_context(settings):
        figure, (batch_axis, scalar_axis) = plt.subplots(
            1, 2, figsize=(8.5, 3.1), gridspec_kw={"wspace": 0.42}
        )
        figure.subplots_adjust(left=0.12, right=0.985, bottom=0.19, top=0.78)

        chunk_limits = [2 * width for width in WIDTHS]
        reports_per_job = report["control"]["documents"]
        for model, marker in zip(MODELS, ("o", "s", "^"), strict=True):
            conditions = report["conditions"][model]
            paired_speedups = [
                conditions[f"s2048-b{width}"]["paired_speedup"]["median"]
                for width in WIDTHS
            ]
            reports_per_hour = [
                reports_per_job * 3600
                / conditions[f"s{limit * 1024}-b1"]["complete_job_seconds"]["median"]
                for limit in chunk_limits
            ]
            style = dict(color=COLORS[model], marker=marker, markersize=4, label=model)
            batch_axis.plot(WIDTHS, paired_speedups, **style)
            scalar_axis.plot(chunk_limits, reports_per_hour, **style)

        batch_axis.set(
            title="(a) GPU batching speedup",
            xlabel="Requested GPU batch width (chunks)",
            ylabel="Job speedup relative to\nbatch width 1 (×)",
            xticks=WIDTHS,
            ylim=(0.93, 1.9),
        )
        batch_axis.axhline(1, color="#787878", linewidth=0.75, linestyle="--")
        scalar_axis.set(
            title="(b) Document throughput by chunk size",
            xlabel="Maximum source chunk size (×1,024 tokens)",
            ylabel="Document throughput\n(reports/hour)",
            xticks=chunk_limits,
            ylim=(0, 900),
        )

        for axis in (batch_axis, scalar_axis):
            axis.spines[["top", "right"]].set_visible(False)
            axis.grid(axis="y", color="#e5e5e5", linewidth=0.7)
            axis.set_axisbelow(True)
            axis.tick_params(labelsize=9)

        handles, labels = batch_axis.get_legend_handles_labels()
        figure.legend(handles, labels, loc="upper center", ncol=3, frameon=False)
        save_plot(figure, output, TWO_SWEEPS_FIGURE)


class Nebula14BAssets:
    def __init__(self, root, output):
        self.root = root
        self.output = output

    def render(self):
        import matplotlib.pyplot as plt
        from matplotlib.lines import Line2D

        report = checked_snapshot(self.root)
        charts = snapshot_charts(report)
        model_handles = [
            Line2D([], [], color=COLORS[model], marker="o", label=model)
            for model in MODELS
        ]
        arm_handles = [
            Line2D(
                [], [], color="#333333", linestyle="-", label="Short-input batching"
            ),
            Line2D(
                [], [], color="#333333", linestyle="--", label="Longer scalar input"
            ),
        ]
        for filename, pair in PANELS.items():
            figure, axes = plt.subplots(1, 2, figsize=(10.8, 3.6), layout="constrained")
            for axis, identifier in zip(axes, pair, strict=True):
                chart = charts[identifier]
                for series in chart["series"]:
                    x = series["xValues"]
                    values = series["values"]
                    lower = [value - low for value, low in zip(values, series["low"])]
                    upper = [
                        high - value for value, high in zip(values, series["high"])
                    ]
                    axis.errorbar(
                        x,
                        values,
                        yerr=(lower, upper),
                        color=COLORS[series["model"]],
                        linestyle="-" if series["arm"] == "batch" else "--",
                        marker="o",
                        markersize=4,
                        linewidth=1.3,
                        capsize=2,
                    )
                axis.set(
                    title=chart["title"],
                    ylabel=chart["units"],
                    ylim=(0.18, 0.22) if identifier == "P05" else (0, None),
                    xlabel="Chunk width or scalar source limit / 2,048",
                    xticks=WIDTHS,
                )
                axis.grid(axis="y", alpha=0.2)

            axes[0].legend(handles=model_handles, loc="upper right", fontsize=8)
            axes[1].legend(handles=arm_handles, loc="best", fontsize=8)
            save_plot(figure, self.output, filename)
            plt.close(figure)

        _render_two_sweeps(report, self.output)

        table = snapshot_table(report)
        lines = [r"\begin{tabular}{llrrrrr}", r"\toprule"]
        for index, row in enumerate(table):
            tex = " & ".join(cell.replace("×", r"\(\times\)") for cell in row)
            lines.append(tex + r" \\")
            if index == 0:
                lines.append(r"\midrule")

        lines.extend([r"\bottomrule", r"\end{tabular}"])
        (self.output / "tables/nebula-three-model-endpoints.tex").write_text(
            "\n".join(lines) + "\n"
        )
        payload = dict(
            charts=charts,
            table=table,
            source_sha256={
                name: file_sha256(self.root / name) for name in (SOURCE, SOURCE_RECEIPT)
            },
        )
        (self.output / "data/nebula_14b_data.json").write_text(
            json.dumps(payload, indent=2) + "\n"
        )
