"""Publish the checked, separately timed 1.5B and 7B Nebula cohorts."""

import csv
import json
import math
from pathlib import Path
from statistics import median

from ..artifacts import file_sha256
from .nebula import SHAPES, WIDTHS
from .style import save_plot


DIRECTORY = "evidence/nebula-model-comparison"
PAYLOADS = (
    "comparison.json",
    "runs.csv",
    "conditions.csv",
    "cross-model-ratios.csv",
    "driver-phases.csv",
    "quality-comparisons.csv",
    "endings-1p5b/screen.json",
    "endings-1p5b/endings.csv",
    "endings-7b/screen.json",
    "endings-7b/endings.csv",
)
INPUT_FILES = tuple(f"{DIRECTORY}/{name}" for name in (*PAYLOADS, "manifest.json"))
MODELS = ("1.5B", "7B")
COLORS = {"1.5B": "#003599", "7B": "#D93F00"}
CAMPAIGNS = {
    "1.5B": "16a2a67dfd6595ad7b6f",
    "7B": "cb10535052329e0c6f11",
}


def checked_model_comparison(root: Path) -> dict:
    """Check retained bytes, complete coverage and calculated comparisons."""
    directory = root / DIRECTORY
    manifest = json.loads((directory / "manifest.json").read_text())
    if set(manifest["files"]) != set(PAYLOADS):
        raise ValueError("Model-comparison evidence has an unexpected scope")

    for name, expected in manifest["files"].items():
        if file_sha256(directory / name) != expected:
            raise ValueError(f"Changed model-comparison evidence: {name}")

    report = json.loads((directory / "comparison.json").read_text())
    expected_conditions = {f"s{size}-b{width}" for size, width in SHAPES}
    expected = {
        (model, condition, repetition)
        for model in MODELS
        for condition in expected_conditions
        for repetition in (1, 2, 3)
    }
    rows = report["runs"]
    indexed = {(r["model"], r["condition_id"], r["repetition"]): r for r in rows}
    if (
        report["state"] != "comparison_ready"
        or report["accepted_timings"] != 66
        or len(rows) != 66
        or set(indexed) != expected
        or report["quality_verdicts"] != dict.fromkeys(MODELS, "inconclusive")
    ):
        raise ValueError("Both completed 33-run model cohorts are required")

    for row in rows:
        baseline = indexed[row["model"], "s2048-b1", row["repetition"]]
        speedup = baseline["complete_job_seconds"] / row["complete_job_seconds"]
        if not math.isclose(row["paired_speedup"], speedup, rel_tol=1e-12):
            raise ValueError("A paired speedup uses a different baseline")

    with (directory / "quality-comparisons.csv").open() as stream:
        comparisons = list(csv.DictReader(stream))
    for model in MODELS:
        selected = [row for row in comparisons if row["model"] == model]
        if len(selected) != 45 or any(
            row["structural_validation"] != "pass"
            or row["baseline_state"] != "success"
            or row["candidate_state"] != "success"
            or row["status"] not in ("pass", "inconclusive")
            for row in selected
        ):
            raise ValueError("Each model requires 45 complete structural comparisons")

    for ratio in report["cross_model_ratios"]:
        condition = ratio["condition_id"]
        times = {
            model: median(
                indexed[model, condition, rep]["complete_job_seconds"]
                for rep in (1, 2, 3)
            )
            for model in MODELS
        }
        if not math.isclose(
            ratio["large_to_small_median_job_ratio"],
            times["7B"] / times["1.5B"],
            rel_tol=1e-12,
        ):
            raise ValueError("A cross-model ratio differs from separate medians")

    endings = {}
    for model, label in zip(MODELS, ("1p5b", "7b"), strict=True):
        screen = json.loads((directory / f"endings-{label}/screen.json").read_text())
        if screen["campaign_id"] != CAMPAIGNS[model]:
            raise ValueError("A stopping screen belongs to a different cohort")

        counts = {}
        with (directory / f"endings-{label}/endings.csv").open() as stream:
            for row in csv.DictReader(stream):
                key = (row["condition_id"], row["document_id"])
                if key in counts or row["hit_token_cap"] not in ("True", "False"):
                    raise ValueError(
                        "Stopping evidence repeats or misclassifies an output"
                    )
                counts[key] = row["hit_token_cap"] == "True"

        if len(counts) != 5500 or len(screen["conditions"]) != 11:
            raise ValueError(
                "Stopping evidence must cover 500 reports in eleven settings"
            )
        for condition in screen["conditions"]:
            identifier = condition["condition_id"]
            selected = [
                value for (name, _), value in counts.items() if name == identifier
            ]
            if (
                identifier not in expected_conditions
                or len(selected) != 500
                or condition["matched_repetitions"] != 3
                or sum(selected) != condition["counts"]["hit_token_cap"]
            ):
                raise ValueError(
                    "Final stopping counts differ from saved document rows"
                )
            endings[model, identifier] = condition["counts"]

    return dict(report, endings=endings)


def model_charts(report: dict) -> dict:
    """Use each model's own baseline; repeat only measured timing quantities."""
    charts = {}
    definitions = (
        ("M01", "complete_job_seconds", "Complete-job time", "seconds"),
        ("M02", "paired_speedup", "Own-model paired speedup", "baseline / candidate"),
        ("M03", "generated_tokens", "Generated work", "tokens"),
        ("M04", "reserved_gib", "Peak reserved GPU memory", "GiB"),
        ("M05", "rouge_l_f1", "Reference overlap", "ROUGE-L F1"),
        ("M06", "final_cap_percent", "Final calls reaching the output cap", "percent"),
    )
    for identifier, field, title, units in definitions:
        series = []
        for model in MODELS:
            for arm in ("batch", "scalar"):
                repetitions = (1,) if identifier in ("M05", "M06") else (1, 2, 3)
                for repetition in repetitions:
                    conditions = [
                        f"s2048-b{width}" if arm == "batch" else f"s{2048 * width}-b1"
                        for width in WIDTHS
                    ]
                    rows = {
                        row["condition_id"]: row
                        for row in report["runs"]
                        if row["model"] == model and row["repetition"] == repetition
                    }
                    values = [
                        report["endings"][model, condition]["hit_token_cap"] / 5
                        if field == "final_cap_percent"
                        else rows[condition][field]
                        for condition in conditions
                    ]
                    series.append(
                        dict(
                            name=f"{model} {arm} R{repetition}",
                            model=model,
                            arm=arm,
                            repetition=repetition,
                            xValues=list(WIDTHS),
                            values=values,
                        )
                    )
        charts[identifier] = dict(
            title=title,
            units=units,
            categories=[],
            series=series,
            source_runs=[
                dict(campaign_id=CAMPAIGNS[row["model"]], run_id=row["run_id"])
                for row in report["runs"]
            ],
        )
    return charts


def model_table(report: dict) -> list:
    """Show representative endpoints without merging the two model baselines."""
    rows = [
        [
            "Model",
            "Input × width",
            "Time (s)",
            "Speedup",
            "Gen. tokens",
            "Reserve GiB",
            "Final cap",
        ]
    ]
    for model in MODELS:
        for condition, label in [
            ("s2048-b1", "2,048 × 1"),
            ("s2048-b15", "2,048 × 15"),
            ("s30720-b1", "30,720 × 1"),
        ]:
            selected = [
                row
                for row in report["runs"]
                if row["model"] == model and row["condition_id"] == condition
            ]
            rows.append(
                [
                    model,
                    label,
                    f"{median(row['complete_job_seconds'] for row in selected):,.0f}",
                    f"{min(row['paired_speedup'] for row in selected):.3f}–"
                    f"{max(row['paired_speedup'] for row in selected):.3f}",
                    f"{selected[0]['generated_tokens']:,}",
                    f"{max(row['reserved_gib'] for row in selected):.2f}",
                    f"{report['endings'][model, condition]['hit_token_cap']}/500",
                ]
            )
    return rows


class ModelComparisonAssets:
    def __init__(self, root: Path, output: Path):
        self.root = root
        self.output = output

    def render(self):
        import matplotlib.pyplot as plt

        report = checked_model_comparison(self.root)
        charts = model_charts(report)
        panels = (
            ("model-comparison-performance", "M01", "M02"),
            ("model-comparison-work-memory", "M03", "M04"),
            ("model-comparison-output", "M05", "M06"),
        )
        for filename, left, right in panels:
            figure, axes = plt.subplots(1, 2, figsize=(10.8, 4.0), layout="constrained")
            for axis, identifier in zip(axes, (left, right), strict=True):
                chart = charts[identifier]
                for series in chart["series"]:
                    label = (
                        f"{series['model']} {series['arm']}"
                        if series["repetition"] == 1
                        else None
                    )
                    axis.plot(
                        series["xValues"],
                        series["values"],
                        color=COLORS[series["model"]],
                        linestyle="-" if series["arm"] == "batch" else "--",
                        marker=("o", "s", "^")[series["repetition"] - 1],
                        markersize=3.5,
                        linewidth=0.9,
                        label=label,
                    )
                axis.set(
                    title=chart["title"],
                    ylabel=chart["units"],
                    xlabel="Chunk width, or scalar source limit / 2,048",
                    xticks=WIDTHS,
                )
                if identifier != "M05":
                    axis.set_ylim(bottom=0)
                else:
                    axis.set_ylim(0.19, 0.22)
                axis.grid(axis="y", alpha=0.2)
            axes[0].legend(fontsize=8)
            save_plot(figure, self.output, filename)
            plt.close(figure)

        table = model_table(report)
        lines = [
            r"\begin{tabular}{llrrrrr}",
            r"\toprule",
            r"Model & Input $\times$ width & Time (s) & Speedup & Generated & GiB & Cap \\",
            r"\midrule",
        ]
        for row in table[1:]:
            formatted = [
                cell.replace("×", r"$\times$").replace("–", "--") for cell in row
            ]
            lines.append(" & ".join(formatted) + r" \\")
        lines.extend([r"\bottomrule", r"\end{tabular}"])
        (self.output / "tables/model-comparison.tex").write_text(
            "\n".join(lines) + "\n"
        )
        payload = dict(
            campaign_ids=CAMPAIGNS,
            accepted_timings=66,
            charts=charts,
            slide_tables={"M07": table},
            source_sha256={name: file_sha256(self.root / name) for name in INPUT_FILES},
            quality_verdicts=report["quality_verdicts"],
        )
        (self.output / "data/model_comparison_data.json").write_text(
            json.dumps(payload, indent=2) + "\n"
        )
