"""Present the separate 1,024-token cohort without replacing earlier results."""

from collections import Counter
import csv
import json
from pathlib import Path

from ..artifacts import file_sha256
from .nebula import (
    FOLLOWUP_CAMPAIGN_ID,
    FOLLOWUP_DIRECTORY,
    FOLLOWUP_INPUT_FILES,
    NebulaAssets,
    SHAPES,
    WIDTHS,
    _write_json,
    checked_nebula,
    nebula_chart_data,
    nebula_slide_tables,
)
from .style import BRAND_COLORS, save_plot
from .nebula_quality import (
    INPUT_FILES as QUALITY_INPUT_FILES,
    checked_quality_pilot,
    quality_pilot_latex,
)

INPUT_FILES = (
    *FOLLOWUP_INPUT_FILES,
    "evidence/nebula-input-shape/quality-review/screen.json",
    *QUALITY_INPUT_FILES,
)


def checked_followup(root: Path) -> dict:
    """Bind all timings and final-call flags to the separately declared cohort."""
    data = checked_nebula(
        root,
        campaign_id=FOLLOWUP_CAMPAIGN_ID,
        output_budget=1024,
    )
    directory = root / FOLLOWUP_DIRECTORY / "quality-review"
    manifest = json.loads((directory / "manifest.json").read_text())
    if manifest["campaign_id"] != FOLLOWUP_CAMPAIGN_ID or set(manifest["files"]) != {
        "screen.json",
        "endings.csv",
    }:
        raise ValueError("The follow-up stopping screen has a different scope")

    for name, expected in manifest["files"].items():
        if file_sha256(directory / name) != expected:
            raise ValueError(f"Changed follow-up stopping evidence: {name}")

    screen = json.loads((directory / "screen.json").read_text())
    if (
        screen["campaign_id"] != FOLLOWUP_CAMPAIGN_ID
        or screen["screened_condition_document_pairs"] != 5500
        or len(screen["conditions"]) != 11
        or {(c["source_tokens"], c["requested_width"]) for c in screen["conditions"]}
        != set(SHAPES)
    ):
        raise ValueError("The stopping screen must cover all eleven conditions")

    counts = {}
    documents = {}
    with (directory / "endings.csv").open() as stream:
        for row in csv.DictReader(stream):
            condition = row["condition_id"]
            documents.setdefault(condition, set())
            if row["document_id"] in documents[condition]:
                raise ValueError("A stopping screen repeats a condition/document pair")
            documents[condition].add(row["document_id"])
            counter = counts.setdefault(condition, Counter())
            for key in (
                "hit_token_cap",
                "eos_reached",
                "cap_without_terminal_punctuation",
                "connector_ending_flag",
            ):
                if row[key] not in {"True", "False"}:
                    raise ValueError("A stopping flag is not a recorded Boolean")
                counter[key] += row[key] == "True"

    for condition in screen["conditions"]:
        identifier = condition["condition_id"]
        if (
            condition["matched_repetitions"] != 3
            or condition["document_count"] != 500
            or len(documents.get(identifier, set())) != 500
            or dict(counts[identifier]) != condition["counts"]
            or counts[identifier]["hit_token_cap"] + counts[identifier]["eos_reached"]
            != 500
        ):
            raise ValueError("Stopping counts differ from the deduplicated outputs")

    return dict(data, stopping_screen=screen)


def followup_charts(data: dict) -> dict:
    """Retain paired timings and count identical outputs once per condition."""
    charts = nebula_chart_data(data, prefix="Q")
    baseline = {
        run["repetition"]: run["complete_job_seconds"]
        for run in data["observations"]
        if (run["chunk_source_tokens"], run["chunk_width"]) == (2048, 1)
    }
    speedup = json.loads(json.dumps(charts["Q01"]))
    speedup.update(
        title="Paired complete-job speedup", units="Baseline / candidate job time"
    )
    indexed = {
        (run["chunk_source_tokens"], run["chunk_width"], run["repetition"]): run
        for run in data["observations"]
    }
    for series in speedup["series"]:
        repetition = int(series["name"][-1])
        selected = [
            indexed[2048, width, repetition]
            if series["arm"] == "batch"
            else indexed[2048 * width, 1, repetition]
            for width in WIDTHS
        ]
        series["values"] = [
            baseline[repetition] / run["complete_job_seconds"] for run in selected
        ]
    speedup["formula"] = "Same-repetition 2048x1 complete-job time / candidate time"
    charts["Q07"] = speedup

    counts = {
        (row["source_tokens"], row["requested_width"]): row["counts"]["hit_token_cap"]
        for row in data["stopping_screen"]["conditions"]
    }
    charts["Q08"] = dict(
        title="Final summaries reaching the 1024-token cap",
        units="Percent of 500 reports",
        categories=[],
        series=[
            dict(
                name=name,
                arm=arm,
                xValues=list(WIDTHS),
                values=[100 * counts[shape] / 500 for shape in shapes],
            )
            for name, arm, shapes in (
                ("Short batches", "batch", [(2048, width) for width in WIDTHS]),
                ("Long scalar", "scalar", [(2048 * width, 1) for width in WIDTHS]),
            )
        ],
        source_runs=charts["Q01"]["source_runs"],
        formula="Final planned call hit_token_cap count / 500; identical repeats deduplicated",
        evidence_status="Stopping outcome only; not an unfinished-output or factual-error rate",
    )
    return charts


def followup_tables(root: Path, data: dict) -> dict:
    """Show the separate budget cohorts without inferring an isolated cap effect."""
    tables = nebula_slide_tables(data, prefix="Q")
    historical = json.loads(
        (root / "evidence/nebula-input-shape/quality-review/screen.json").read_text()
    )
    rows = [["S × width", "256 cap", "1024 cap"]]
    for shape in [(2048, 1), (2048, 15), (30720, 1)]:
        values = []
        for screen in [historical, data["stopping_screen"]]:
            condition = next(
                row
                for row in screen["conditions"]
                if (row["source_tokens"], row["requested_width"]) == shape
            )
            values.append(str(condition["counts"]["hit_token_cap"]))
        rows.append([f"{shape[0]:,} × {shape[1]}", *values])
    tables["Q06"] = rows
    tables["Q09"] = checked_quality_pilot(root)["slide_table"]
    return tables


class Nebula1024Assets(NebulaAssets):
    """Generate separate figures and native chart coordinates for the follow-up."""

    def __init__(self, root: Path, output: Path):
        super().__init__(root, output, output_budget=1024)

    def render(self) -> None:
        import matplotlib.pyplot as plt
        from matplotlib.lines import Line2D

        data = checked_followup(self.root)
        super().render()
        charts = followup_charts(data)
        for name, identifiers in (
            ("nebula-1024-speedup-stopping", ("Q07", "Q08")),
            ("nebula-1024-occupancy", ("Q03",)),
        ):
            figure, axes = plt.subplots(
                1,
                len(identifiers),
                figsize=(7.1, 3.1),
                layout="constrained",
                squeeze=False,
            )
            for axis, identifier in zip(axes[0], identifiers, strict=True):
                chart = charts[identifier]
                for index, series in enumerate(chart["series"]):
                    color = BRAND_COLORS[
                        "blue" if series["arm"] == "batch" else "orange"
                    ]
                    axis.plot(
                        series["xValues"],
                        series["values"],
                        color=color,
                        marker=("o", "s", "^")[index % 3],
                        markersize=4,
                        linewidth=1.2,
                    )
                axis.set(
                    xticks=WIDTHS,
                    xlabel="Nominal source tokens / 2,048",
                    ylabel=chart["units"],
                    title=chart["title"],
                )
                if identifier == "Q08":
                    axis.set_ylim(0, 25)
                if identifier == "Q07":
                    axis.set_ylim(0, 3.5)
                if identifier == "Q03":
                    axis.plot(
                        WIDTHS,
                        WIDTHS,
                        color="gray",
                        linestyle=":",
                        label="Requested width",
                    )
                    axis.set_xlabel("Requested chunk width")
                    axis.legend(fontsize=8)
                axis.tick_params(labelsize=8)
                axis.xaxis.label.set_size(8)
                axis.yaxis.label.set_size(8)
                axis.title.set_size(9)
                axis.grid(axis="y", alpha=0.18)
            legend_entries = [("blue", "Short batches")]
            if identifiers != ("Q03",):
                legend_entries.append(("orange", "Long scalar"))
            figure.legend(
                handles=[
                    Line2D([], [], color=BRAND_COLORS[color], label=label)
                    for color, label in legend_entries
                ],
                loc="outside upper center",
                ncol=2,
                frameon=False,
                fontsize=8,
            )
            save_plot(figure, self.output, name)

        path = self.output / "data/nebula_1024_data.json"
        payload = json.loads(path.read_text())
        pilot = checked_quality_pilot(self.root)
        payload.update(
            stopping_screen=data["stopping_screen"],
            charts=charts,
            slide_tables=followup_tables(self.root, data),
            automated_quality_pilot=pilot,
            source_sha256={name: file_sha256(self.root / name) for name in INPUT_FILES},
        )
        _write_json(path, payload)
        (self.output / "tables/nebula-quality-metric.tex").write_text(
            quality_pilot_latex(pilot)
        )
