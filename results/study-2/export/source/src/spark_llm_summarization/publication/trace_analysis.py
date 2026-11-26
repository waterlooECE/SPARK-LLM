"""Select checked local trace findings for the paper and editable slide charts."""

from collections import Counter, defaultdict
import csv
import json
import math
from pathlib import Path
import shutil
from statistics import median

from ..artifacts import file_sha256
from ..measurement.nebula_trace_analysis import FOCUS_SHAPES, grouped_reports
from .model_comparison import CAMPAIGNS, checked_model_comparison
from .nebula_14b import MODELS, SOURCE, checked_snapshot
from .style import save_plot

DIRECTORY = "evidence/nebula-trace-analysis-three-models"
FIGURES = ("trace-source-length", "trace-batching")
PAYLOADS = (
    "README.md",
    "analysis.json",
    "batch-runs.csv",
    "batch-widths.csv",
    "length-strata.csv",
    "length-bins.csv",
    "report-medians.csv",
    "plot-provenance.json",
    *(
        f"figures/{name}.{extension}"
        for name in FIGURES
        for extension in ("pdf", "png", "svg")
    ),
)
INPUT_FILES = tuple(f"{DIRECTORY}/{name}" for name in (*PAYLOADS, "manifest.json"))
WIDTHS = (1, 2, 4, 8, 12, 15)
SHAPE_LABELS = ("2,048 × 1", "2,048 × 15", "30,720 × 1")
SHAPE_COLORS = ("#003599", "#D93F00", "#607000")
MODEL_COLORS = ("#003599", "#D93F00", "#00765B")


def checked_trace_analysis(root: Path) -> dict:
    """Verify retained bytes, reused runs, report groups and physical batch counts."""
    directory = root / DIRECTORY
    manifest = json.loads((directory / "manifest.json").read_text())
    if set(manifest["files"]) != set(PAYLOADS):
        raise ValueError("Trace-analysis evidence has an unexpected scope")

    for name, checksum in manifest["files"].items():
        if file_sha256(directory / name) != checksum:
            raise ValueError(f"Changed trace-analysis evidence: {name}")

    comparison_path = root / SOURCE
    if file_sha256(comparison_path) != manifest["source_comparison"]["sha256"]:
        raise ValueError("Trace analysis uses a different completed model comparison")

    comparison = checked_snapshot(root)
    quality = {
        **checked_model_comparison(root)["quality_verdicts"],
        "14B": comparison["quality"]["full_preservation_verdict"],
    }
    report = json.loads((directory / "analysis.json").read_text())
    if (
        report["state"] != "complete"
        or report["accepted_runs"] != 99
        or report["unique_reports"] != 500
        or report["report_timing_observations"] != 49500
        or report["distinct_report_condition_observations"] != 16500
        or report["quality_verdicts"] != quality
        or report["campaign_ids"] != {**CAMPAIGNS, "14B": comparison["campaign_id"]}
    ):
        raise ValueError("Trace analysis must reuse the completed 99-run cohort")

    references = {(row["model"], row["run_id"]): row for row in comparison["runs"]}
    runs = {(row["model"], row["run_id"]): row for row in report["runs"]}
    if len(report["runs"]) != 99 or runs.keys() != references.keys():
        raise ValueError("Trace analysis omits or duplicates accepted runs")

    for key, row in runs.items():
        reference = references[key]
        if (
            row["condition_id"] != reference["condition_id"]
            or row["repetition"] != reference["repetition"]
            or row["complete_job_seconds"] != reference["complete_job_seconds"]
            or not math.isclose(
                row["mean_chunk_batch_width"] * row["chunk_batches"],
                reference["chunk_calls"],
            )
            or row["merge_batches"] != reference["merge_calls"]
        ):
            raise ValueError("Trace run differs from the accepted job or call counts")

        total = row["chunk_generate_seconds"] + row["merge_generate_seconds"]
        if not math.isclose(
            row["scalar_merge_generate_percent"],
            100 * row["merge_generate_seconds"] / total,
        ):
            raise ValueError("Scalar merge share differs from unique generation timers")

    histogram = defaultdict(Counter)
    for row in report["batch_widths"]:
        histogram[row["model"], row["run_id"]][row["observed_chunk_width"]] += row[
            "tensor_batches"
        ]
    for key, run in runs.items():
        widths = histogram[key]
        expected_full = 100 * widths[run["requested_width"]] / run["chunk_batches"]
        if sum(widths.values()) != run["chunk_batches"] or not math.isclose(
            run["full_chunk_batch_percent"], expected_full
        ):
            raise ValueError("Observed width histogram differs from chunk-batch counts")

    with (directory / "report-medians.csv").open() as stream:
        strings = {"model", "condition_id", "document_id"}
        medians = [
            {
                key: value if key in strings else float(value)
                for key, value in row.items()
            }
            for row in csv.DictReader(stream)
        ]
    identities = {
        (row["model"], row["condition_id"], row["document_id"]) for row in medians
    }
    counts = Counter((row["model"], row["condition_id"]) for row in medians)
    if (
        len(medians) != 16500
        or len(identities) != 16500
        or set(counts.values()) != {500}
        or len(counts) != 33
        or any(row["timing_repetitions"] != 3 for row in medians)
    ):
        raise ValueError("Need 500 distinct report medians for every model and shape")

    for field, name in [("length_stratum", "strata"), ("length_bin", "bins")]:
        if grouped_reports(medians, field) != report[name]:
            raise ValueError(f"Trace {name} differ from per-report medians")

    return report


def trace_charts(report: dict) -> dict:
    """Keep source-length medians distinct from job timings and hardware samples."""
    charts = {}
    campaigns = report["campaign_ids"]
    for identifiers, quantity, units in [
        (("T01", "T02", "T09"), "report_elapsed_seconds", "seconds"),
        (("T05", "T06", "T10"), "generated_tokens", "thousand tokens"),
    ]:
        for identifier, model in zip(identifiers, MODELS, strict=True):
            series = []
            for condition, label, color in zip(
                FOCUS_SHAPES, SHAPE_LABELS, SHAPE_COLORS, strict=True
            ):
                rows = sorted(
                    (
                        row
                        for row in report["bins"]
                        if row["model"] == model and row["condition_id"] == condition
                    ),
                    key=lambda row: row["length_bin"],
                )
                scale = 1000 if quantity == "generated_tokens" else 1
                series.append(
                    dict(
                        name=label,
                        values=[row[quantity + "_median"] / scale for row in rows],
                        xValues=[row["source_tokens_median"] / 1000 for row in rows],
                        color=color,
                    )
                )
            charts[identifier] = dict(
                title=f"Qwen2.5-{model}",
                units=units,
                categories=[],
                series=series,
                source_runs=[
                    dict(campaign_id=campaigns[model], run_id=row["run_id"])
                    for row in report["runs"]
                    if row["model"] == model and row["condition_id"] in FOCUS_SHAPES
                ],
            )

    def values(model: str, field: str) -> list[float]:
        return [
            median(
                row[field]
                for row in report["runs"]
                if row["model"] == model and row["condition_id"] == f"s2048-b{width}"
            )
            for width in WIDTHS
        ]

    sources = [
        dict(campaign_id=campaigns[row["model"]], run_id=row["run_id"])
        for row in report["runs"]
        if row["chunk_source_tokens"] == 2048
    ]
    charts["T03"] = dict(
        title="Observed chunk-batch width",
        units="calls per batch",
        categories=[],
        series=[
            dict(
                name="Requested",
                xValues=list(WIDTHS),
                values=list(WIDTHS),
                color="#787878",
                dotted=True,
            ),
            dict(
                name="Observed, all models",
                xValues=list(WIDTHS),
                values=values("1.5B", "mean_chunk_batch_width"),
                color=SHAPE_COLORS[0],
            ),
        ],
        source_runs=sources,
    )
    if any(
        values("1.5B", "mean_chunk_batch_width")
        != values(model, "mean_chunk_batch_width")
        for model in MODELS[1:]
    ):
        raise ValueError(
            "The shared observed-width line requires identical model values"
        )

    charts["T04"] = dict(
        title="Scalar merge share",
        units="percent of generation timers",
        categories=[],
        series=[
            dict(
                name=model,
                xValues=list(WIDTHS),
                values=values(model, "scalar_merge_generate_percent"),
                color=color,
            )
            for model, color in zip(MODELS, MODEL_COLORS, strict=True)
        ],
        source_runs=sources,
    )
    for identifier, model in zip(("T07", "T08", "T11"), MODELS, strict=True):
        charts[identifier] = dict(
            title=f"Qwen2.5-{model}",
            units="minutes",
            categories=[str(width) for width in WIDTHS],
            series=[
                dict(
                    name=label,
                    values=[value / 60 for value in values(model, field)],
                    color=color,
                )
                for field, label, color in [
                    ("chunk_generate_seconds", "Chunk batches", SHAPE_COLORS[0]),
                    ("merge_generate_seconds", "Scalar merges", "#EAAB00"),
                ]
            ],
            source_runs=[
                row for row in sources if row["campaign_id"] == campaigns[model]
            ],
        )
    return charts


def _batching_figure(charts: dict, output: Path) -> None:
    """Show shared batch fill and compare model-specific timers in one figure."""
    import matplotlib.pyplot as plt
    from matplotlib.lines import Line2D

    figure, (fill_axis, timer_axis) = plt.subplots(
        1, 2, figsize=(10.5, 3.85), layout="constrained"
    )
    for series in charts["T03"]["series"]:
        requested = series.get("dotted", False)
        fill_axis.plot(
            series["xValues"],
            series["values"],
            color=series["color"],
            linestyle="--" if requested else "-",
            marker=None if requested else "o",
            markersize=4,
            label="Requested" if requested else "Observed (all three models)",
        )

    fill_axis.set_title("(a) Shared chunk-batch fill")
    fill_axis.set_ylabel("Chunk calls per tensor batch")
    fill_axis.set_ylim(0, 16)
    fill_axis.legend(loc="upper left", frameon=False, fontsize=9)

    timer_styles = ("-", "--")
    for identifier, color in zip(("T07", "T08", "T11"), MODEL_COLORS, strict=True):
        for series, linestyle in zip(
            charts[identifier]["series"], timer_styles, strict=True
        ):
            timer_axis.plot(
                WIDTHS,
                series["values"],
                color=color,
                linestyle=linestyle,
                marker="o" if linestyle == "-" else None,
                markersize=4,
            )

    timer_axis.set_title("(b) Generation time by model and stage")
    timer_axis.set_ylabel("Generation timers (min)")
    timer_axis.set_ylim(bottom=0)
    legend = [
        Line2D([], [], color=color, label=model)
        for model, color in zip(MODELS, MODEL_COLORS, strict=True)
    ]
    legend.extend(
        Line2D([], [], color="#555555", linestyle=linestyle, label=series["name"])
        for series, linestyle in zip(
            charts["T07"]["series"], timer_styles, strict=True
        )
    )
    timer_axis.legend(
        handles=legend, loc="upper right", frameon=False, fontsize=9, ncols=2
    )

    for axis in (fill_axis, timer_axis):
        axis.set_xlabel("Requested chunk batch width")
        axis.set_xticks(WIDTHS)
        axis.spines[["top", "right"]].set_visible(False)
        axis.grid(True, axis="y", color="#e4e4e4", linewidth=0.6)
        axis.xaxis.grid(False)
        axis.set_axisbelow(True)

    save_plot(figure, output, "trace-batching")


class TraceAnalysisAssets:
    def __init__(self, root: Path, output: Path):
        self.root = root
        self.output = output

    def render(self) -> None:
        report = checked_trace_analysis(self.root)
        charts = trace_charts(report)
        for extension in ("pdf", "png", "svg"):
            filename = f"trace-source-length.{extension}"
            shutil.copy2(
                self.root / DIRECTORY / "figures" / filename,
                self.output / "figures" / filename,
            )

        _batching_figure(charts, self.output)
        payload = dict(
            charts=charts,
            accepted_timings=report["accepted_runs"],
            report_timing_observations=report["report_timing_observations"],
            unique_reports=report["unique_reports"],
            quality_verdicts=report["quality_verdicts"],
            source_sha256={name: file_sha256(self.root / name) for name in INPUT_FILES},
        )
        (self.output / "data/trace_analysis_data.json").write_text(
            json.dumps(payload, indent=2) + "\n"
        )
