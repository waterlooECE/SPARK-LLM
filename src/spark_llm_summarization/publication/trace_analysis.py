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
from .model_comparison import CAMPAIGNS, MODELS, checked_model_comparison

DIRECTORY = "evidence/nebula-trace-analysis"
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
COLORS = ("#003599", "#D93F00", "#607000")


def checked_trace_analysis(root: Path) -> dict:
    """Verify retained bytes, reused runs, report groups and physical batch counts."""
    directory = root / DIRECTORY
    manifest = json.loads((directory / "manifest.json").read_text())
    if set(manifest["files"]) != set(PAYLOADS):
        raise ValueError("Trace-analysis evidence has an unexpected scope")

    for name, checksum in manifest["files"].items():
        if file_sha256(directory / name) != checksum:
            raise ValueError(f"Changed trace-analysis evidence: {name}")

    comparison_path = root / "evidence/nebula-model-comparison/comparison.json"
    if file_sha256(comparison_path) != manifest["source_comparison"]["sha256"]:
        raise ValueError("Trace analysis uses a different completed model comparison")

    comparison = checked_model_comparison(root)
    report = json.loads((directory / "analysis.json").read_text())
    if (
        report["state"] != "complete"
        or report["accepted_runs"] != 66
        or report["unique_reports"] != 500
        or report["report_timing_observations"] != 33000
        or report["distinct_report_condition_observations"] != 11000
        or report["quality_verdicts"] != comparison["quality_verdicts"]
    ):
        raise ValueError("Trace analysis must reuse the completed 66-run cohort")

    references = {(row["model"], row["run_id"]): row for row in comparison["runs"]}
    runs = {(row["model"], row["run_id"]): row for row in report["runs"]}
    if len(report["runs"]) != 66 or runs.keys() != references.keys():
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
        len(medians) != 11000
        or len(identities) != 11000
        or set(counts.values()) != {500}
        or len(counts) != 22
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
    for prefix, quantity, units in [
        (1, "report_elapsed_seconds", "seconds"),
        (5, "generated_tokens", "thousand tokens"),
    ]:
        for index, model in enumerate(MODELS):
            series = []
            for condition, label, color in zip(
                FOCUS_SHAPES, SHAPE_LABELS, COLORS, strict=True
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
            charts[f"T{prefix + index:02d}"] = dict(
                title=f"Qwen2.5-{model}",
                units=units,
                categories=[],
                series=series,
                source_runs=[
                    dict(campaign_id=CAMPAIGNS[model], run_id=row["run_id"])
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
        dict(campaign_id=CAMPAIGNS[row["model"]], run_id=row["run_id"])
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
                name="Observed, both models",
                xValues=list(WIDTHS),
                values=values("1.5B", "mean_chunk_batch_width"),
                color=COLORS[0],
            ),
        ],
        source_runs=sources,
    )
    if values("1.5B", "mean_chunk_batch_width") != values(
        "7B", "mean_chunk_batch_width"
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
            for model, color in zip(MODELS, COLORS)
        ],
        source_runs=sources,
    )
    for index, model in enumerate(MODELS):
        charts[f"T{7 + index:02d}"] = dict(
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
                    ("chunk_generate_seconds", "Chunk batches", COLORS[0]),
                    ("merge_generate_seconds", "Scalar merges", "#EAAB00"),
                ]
            ],
            source_runs=[
                row for row in sources if row["campaign_id"] == CAMPAIGNS[model]
            ],
        )
    return charts


class TraceAnalysisAssets:
    def __init__(self, root: Path, output: Path):
        self.root = root
        self.output = output

    def render(self) -> None:
        report = checked_trace_analysis(self.root)
        for name in FIGURES:
            for extension in ("pdf", "png", "svg"):
                filename = f"{name}.{extension}"
                shutil.copy2(
                    self.root / DIRECTORY / "figures" / filename,
                    self.output / "figures" / filename,
                )

        payload = dict(
            charts=trace_charts(report),
            accepted_timings=66,
            report_timing_observations=33000,
            unique_reports=500,
            quality_verdicts=report["quality_verdicts"],
            source_sha256={name: file_sha256(self.root / name) for name in INPUT_FILES},
        )
        (self.output / "data/trace_analysis_data.json").write_text(
            json.dumps(payload, indent=2) + "\n"
        )
