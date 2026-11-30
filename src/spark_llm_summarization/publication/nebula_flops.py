"""Publish logical arithmetic estimates from the matched Experiment 9 jobs."""

from collections import defaultdict
import csv
import json
import math
from pathlib import Path
from statistics import median

from ..artifacts import file_sha256
from .nebula import WIDTHS
from .nebula_14b import COLORS, MODELS
from .style import plot_observed_range, save_plot
from .trace_analysis import DIRECTORY as TRACE_DIRECTORY, checked_trace_analysis

EVIDENCE = "evidence/nebula-flop-estimates"
DATA = "docs/report/data/nebula_flop_data.json"
FIGURE = "nebula-flop-estimates"
CONFIGS = {model: f"model-configs/{model}.json" for model in MODELS}
FILES = ("runs.csv", "verification.json", *CONFIGS.values())
INPUT_FILES = tuple(f"{EVIDENCE}/{name}" for name in ("manifest.json", *FILES))
SWEEPS = (
    ("Batch width at 2,048 tokens", "Requested chunk batch width", list(WIDTHS)),
    (
        "Chunk size at width one",
        "Source tokens per chunk (×1,024)",
        [2 * n for n in WIDTHS],
    ),
)
CHART_IDS = ("P08", "P09", "P10", "P11")


def _checked_rows(root: Path) -> tuple[list[dict], dict, dict]:
    evidence = root / EVIDENCE
    manifest = json.loads((evidence / "manifest.json").read_bytes())
    hashes = {name: file_sha256(evidence / name) for name in FILES}
    if manifest != dict(
        format_version=1, purpose="logical_flop_estimates", files=hashes
    ):
        raise ValueError("FLOP estimate evidence differs from its checksum manifest")

    receipt = json.loads((evidence / "verification.json").read_bytes())
    trace_manifest = f"{TRACE_DIRECTORY}/manifest.json"
    trace_hash = file_sha256(root / trace_manifest)
    if (
        trace_hash != receipt["trace_manifest_sha256"]
        or receipt["benchmark_runs"] != 99
        or receipt["conditions"] != 33
        or receipt["verified_trace_files"] != 297
        or any(
            hashes[path] != receipt["models"][model]["config_sha256"]
            for model, path in CONFIGS.items()
        )
    ):
        raise ValueError(
            "FLOP estimate receipt differs from the traces or model configs"
        )

    trace = checked_trace_analysis(root)
    accepted = {(run["model"], run["run_id"]): run for run in trace["runs"]}
    with (evidence / "runs.csv").open(newline="") as stream:
        rows = list(csv.DictReader(stream))

    if (
        len(rows) != len(accepted)
        or {(row["model"], row["run_id"]) for row in rows} != accepted.keys()
    ):
        raise ValueError("FLOP estimates must cover each accepted job exactly once")

    for row in rows:
        run = accepted[row["model"], row["run_id"]]
        work = int(row["model_flops"])
        generation_seconds = float(row["generation_seconds"])
        if (
            row["condition_id"] != run["condition_id"]
            or int(row["repetition"]) != run["repetition"]
            or int(row["chunk_tokens"]) != run["chunk_source_tokens"]
            or int(row["batch_width"]) != run["requested_width"]
            or float(row["job_seconds"]) != run["complete_job_seconds"]
            or generation_seconds <= 0
            or not math.isclose(
                generation_seconds,
                run["chunk_generate_seconds"] + run["merge_generate_seconds"],
                rel_tol=1e-12,
            )
            or work <= 0
            or work != int(row["chunk_flops"]) + int(row["merge_flops"])
        ):
            raise ValueError(
                f"FLOP estimate differs from accepted trace: {row['run_id']}"
            )

    sources = {name: file_sha256(root / name) for name in INPUT_FILES}
    sources[trace_manifest] = trace_hash
    return rows, trace["campaign_ids"], sources


def flop_payload(root: Path) -> dict:
    """Bind editable median series and observed ranges to the accepted jobs."""
    rows, campaigns, hashes = _checked_rows(root)
    conditions = defaultdict(list)
    for row in rows:
        conditions[row["model"], row["condition_id"]].append(row)

    charts = {}
    for index, identifier in enumerate(CHART_IDS):
        sweep = index % 2
        title, _, positions = SWEEPS[sweep]
        shapes = [
            f"s{position * 1024}-b1" if sweep else f"s2048-b{position}"
            for position in positions
        ]
        is_rate = index < 2
        units = "TFLOP/s during generation" if is_rate else "Work (% of own baseline)"
        series, references = [], []
        for model in MODELS:
            baseline = median(
                int(row["model_flops"]) for row in conditions[model, "s2048-b1"]
            )
            values = []
            for shape in shapes:
                runs = conditions[model, shape]
                if len(runs) != 3:
                    raise ValueError(f"Expected three FLOP estimates: {model} {shape}")

                values.append(
                    [
                        int(row["model_flops"])
                        / 1e12
                        / float(row["generation_seconds"])
                        if is_rate
                        else 100 * int(row["model_flops"]) / baseline
                        for row in runs
                    ]
                )
                references.extend(
                    dict(campaign_id=campaigns[model], run_id=row["run_id"])
                    for row in runs
                )

            series.append(
                dict(
                    name=model,
                    model=model,
                    xValues=positions,
                    values=[median(group) for group in values],
                    low=[min(group) for group in values],
                    high=[max(group) for group in values],
                    repetitions=[len(group) for group in values],
                )
            )

        charts[identifier] = dict(
            title=title, units=units, series=series, source_runs=references
        )

    return dict(charts=charts, source_sha256=hashes)


class NebulaFlopAssets:
    def __init__(self, root: Path, output: Path):
        self.root = root
        self.output = output

    def render(self) -> None:
        import matplotlib.pyplot as plt

        payload = flop_payload(self.root)
        figure, axes = plt.subplots(2, 2, figsize=(10.5, 5.9), sharey="row")
        figure.subplots_adjust(
            left=0.11, right=0.97, bottom=0.12, top=0.84, hspace=0.34, wspace=0.16
        )
        for index, (axis, chart) in enumerate(
            zip(axes.flat, payload["charts"].values())
        ):
            for series in chart["series"]:
                color = COLORS[series["model"]]
                if index < 2:
                    plot_observed_range(
                        axis,
                        series["xValues"],
                        [series["low"], series["values"], series["high"]],
                        color=color,
                        label=series["name"],
                    )
                else:
                    axis.plot(
                        series["xValues"],
                        series["values"],
                        color=color,
                        marker="o",
                        markersize=4,
                        linewidth=1.5,
                    )

            title, label, positions = SWEEPS[index % 2]
            axis.set_xticks(positions)
            axis.grid(axis="y", alpha=0.23)
            axis.set_axisbelow(True)
            axis.spines[["top", "right"]].set_visible(False)
            if index < 2:
                axis.set_title(title)
                axis.set_ylim(0, 33)
            else:
                axis.set_xlabel(label)
                axis.set_ylim(85, 104)
                axis.axhline(100, color="#787878", linestyle="--", linewidth=0.8)

        axes[0, 0].set_ylabel("Generation rate (TFLOP/s)")
        axes[1, 0].set_ylabel("Work (% of own baseline)")
        handles, labels = axes[0, 0].get_legend_handles_labels()
        figure.legend(handles, labels, loc="upper center", ncol=3, frameon=False)
        save_plot(figure, self.output, FIGURE)

        (self.output / "data" / Path(DATA).name).write_text(
            json.dumps(payload, indent=2) + "\n"
        )
