"""Retain and present the completed single-GPU input-shape study."""

import hashlib
import json
import math
from pathlib import Path
from statistics import median, stdev

from ..artifacts import file_sha256
from ..experiments.output_budget_analysis import (
    budget_stopping_table,
    checked_budget_comparison,
)
from .style import BRAND_COLORS, plot_observed_range, save_plot

DIRECTORY = "evidence/nebula-input-shape"
CAMPAIGN_ID = "2d503ecb2eccc4fdb76b"
FOLLOWUP_DIRECTORY = "evidence/nebula-input-shape-1024"
FOLLOWUP_CAMPAIGN_ID = "16a2a67dfd6595ad7b6f"
FOLLOWUP_INPUT_FILES = tuple(
    f"{FOLLOWUP_DIRECTORY}/{name}.json"
    for name in ("manifest", "analysis", "receipts", "plan", "requirements")
) + tuple(
    f"{FOLLOWUP_DIRECTORY}/quality-review/{name}"
    for name in ("screen.json", "endings.csv", "manifest.json")
)
WIDTHS = (1, 2, 4, 8, 12, 15)
SHAPES = tuple((2048, width) for width in WIDTHS) + tuple(
    (2048 * width, 1) for width in WIDTHS[1:]
)
INPUT_FILES = tuple(
    f"{DIRECTORY}/{name}.json"
    for name in ("manifest", "analysis", "receipts", "plan", "requirements")
) + tuple(
    f"evidence/nebula-output-budget/{name}.json"
    for name in ("comparison", "cases", "manifest")
)


def _write_json(path: Path, data: dict) -> None:
    path.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")


def retain_nebula(
    study: Path,
    analysis: Path,
    archive: Path,
    output: Path,
    *,
    campaign_id: str = CAMPAIGN_ID,
    output_budget: int = 256,
) -> None:
    """Verify saved analysis bytes and retain compact measurements, not raw traces.

    The original campaign stays unchanged. Large metrics are projected to their
    measured aggregates; the manifest records the full original file hashes.
    """
    campaign = study / "input-shape"
    exported = analysis / "input-shape-export"
    quality_directory = analysis / "input-shape-quality"
    origins = {}
    for directory in (exported, quality_directory):
        provenance = json.loads((directory / "provenance.json").read_text())
        if provenance["campaign_id"] != campaign_id:
            raise ValueError("Unexpected Nebula analysis campaign")

        for name, expected in provenance["output_files"].items():
            if file_sha256(directory / name) != expected:
                raise ValueError(f"Changed Nebula analysis output: {name}")

        for name, expected in provenance["input_files"].items():
            if file_sha256(campaign / name) != expected:
                raise ValueError(f"Changed Nebula campaign input: {name}")

        origins[directory.name] = {
            "provenance_sha256": file_sha256(directory / "provenance.json"),
            "output_files": provenance["output_files"],
        }

    summary = json.loads((exported / "campaign-summary.json").read_text())
    plot = json.loads((exported / "plot-data.json").read_text())
    quality = json.loads((quality_directory / "quality-report.json").read_text())
    if not summary["complete"] or summary["run_states"] != {"success": 33}:
        raise ValueError("Nebula retention requires all 33 completed runs")

    observations = []
    receipts = {}
    original_hashes = {}
    summary_runs = {run["run_id"]: run for run in summary["runs"]}
    scores = {run["run_id"]: run for run in quality["runs"]}
    for run in plot["runs"]:
        identifier = run["run_id"]
        receipt = campaign / "attempts" / identifier / "attempt-0001/result"
        original = {}
        for name in ("timing", "resolved-config", "metrics", "worker-pool"):
            path = receipt / f"{name}.json"
            original[name] = json.loads(path.read_text())
            original_hashes[path.relative_to(campaign).as_posix()] = file_sha256(path)

        metrics = original["metrics"]
        receipts[identifier] = {
            "timing": original["timing"],
            "config": original["resolved-config"],
            "worker_pool": original["worker-pool"],
            "metrics": {
                key: metrics[key]
                for key in (
                    "complete_job_seconds",
                    "document_count",
                    "source_tokens",
                    "allocated_gpus",
                    "work",
                    "work_by_stage",
                    "realized_batch_widths",
                )
            },
        }
        workers = [
            worker for worker in plot["workers"] if worker["run_id"] == identifier
        ]
        if len(workers) != 1:
            raise ValueError("Nebula study must have one observed worker per run")

        observation = {
            key: value
            for key, value in run.items()
            if key not in {"human_review_status", "result", "error"}
        }
        observation["worker"] = workers[0]
        observation["rouge"] = scores[identifier]["mean"]
        observation["output_hashes_sha256"] = hashlib.sha256(
            json.dumps(
                summary_runs[identifier]["output_hashes"], sort_keys=True
            ).encode()
        ).hexdigest()
        observations.append(observation)

    data = dict(
        campaign_id=campaign_id,
        complete=quality["campaign_complete"],
        observations=observations,
        acceptance=quality["acceptance"],
        quality_comparisons=[
            {key: value for key, value in pair.items() if key != "per_document"}
            for pair in quality["comparisons"]
        ],
    )
    output.mkdir(parents=True, exist_ok=False)
    _write_json(output / "analysis.json", data)
    _write_json(output / "receipts.json", receipts)
    for source, name in (
        (campaign / "plan.json", "plan.json"),
        (quality_directory / "requirements.json", "requirements.json"),
    ):
        (output / name).write_bytes(source.read_bytes())

    _write_json(
        output / "manifest.json",
        dict(
            format_version=1,
            campaign_id=campaign_id,
            archive=dict(
                name=archive.name,
                bytes=archive.stat().st_size,
                sha256=file_sha256(archive),
            ),
            original_analysis=origins,
            original_receipts=original_hashes,
            files={path.name: file_sha256(path) for path in sorted(output.iterdir())},
        ),
    )
    checked_nebula(
        output.parent.parent,
        directory=output,
        campaign_id=campaign_id,
        output_budget=output_budget,
    )


def checked_nebula(
    root: Path,
    directory: Path | None = None,
    *,
    campaign_id: str = CAMPAIGN_ID,
    output_budget: int = 256,
) -> dict:
    """Reject missing conditions, altered timing/work, or changed quality scope."""
    if (campaign_id, output_budget) not in {
        (CAMPAIGN_ID, 256),
        (FOLLOWUP_CAMPAIGN_ID, 1024),
    }:
        raise ValueError("Nebula publication must select a declared cohort")

    name = DIRECTORY if output_budget == 256 else FOLLOWUP_DIRECTORY
    directory = directory or root / name
    manifest = json.loads((directory / "manifest.json").read_text())
    if set(manifest["files"]) != {
        "analysis.json",
        "receipts.json",
        "plan.json",
        "requirements.json",
    }:
        raise ValueError("Nebula manifest omits a required compact input")

    for name, expected in manifest["files"].items():
        if file_sha256(directory / name) != expected:
            raise ValueError(f"Changed Nebula evidence: {name}")

    data = json.loads((directory / "analysis.json").read_text())
    receipts = json.loads((directory / "receipts.json").read_text())
    plan = json.loads((directory / "plan.json").read_text())
    runs = data["observations"]
    expected = {(size, width, rep) for size, width in SHAPES for rep in (1, 2, 3)}
    actual = {
        (run["chunk_source_tokens"], run["chunk_width"], run["repetition"])
        for run in runs
    }
    if (
        manifest["campaign_id"] != campaign_id
        or data["campaign_id"] != campaign_id
        or plan["campaign_id"] != campaign_id
        or not data["complete"]
        or len(runs) != 33
        or actual != expected
        or set(receipts) != {run["run_id"] for run in runs}
    ):
        raise ValueError(
            "Nebula conditions or repetitions differ from the completed plan"
        )

    for run in runs:
        receipt = receipts[run["run_id"]]
        timing, config, metrics = (
            receipt[key] for key in ("timing", "config", "metrics")
        )
        elapsed = (timing["finish_monotonic_ns"] - timing["start_monotonic_ns"]) / 1e9
        if (
            elapsed <= 0
            or not math.isclose(run["complete_job_seconds"], elapsed)
            or not math.isclose(metrics["complete_job_seconds"], elapsed)
            or not math.isclose(timing["complete_job_seconds"], elapsed)
            or run["state"] != "success"
            or run["attempt_count"] != 1
            or run["document_count"] != 500
            or metrics["document_count"] != 500
            or run["source_tokens"] != metrics["source_tokens"]
            or run["source_tokens"] != 5276717
            or config["chunking"]["max_source_tokens"] != run["chunk_source_tokens"]
            or config["batching"]["chunk_width"] != run["chunk_width"]
            or config["batching"]["max_inflight_documents"] != 2
            or config["batching"]["merge_width"] != 1
            or config["execution"]["partitions"] != 12
            or config["execution"]["gpu_workers"] != 1
            or config["execution"]["partition_policy"] != "token_balanced"
            or config["model"]["name"] != "Qwen/Qwen2.5-1.5B-Instruct"
            or config["model"]["revision"] != "989aa7980e4cf806f80c7fef2b1adb7bc71aa306"
            or config["model"]["weight_format"] != "fp16"
            or config["generation"]["max_new_tokens"] != output_budget
        ):
            raise ValueError(f"Nebula timing or controls differ: {run['run_id']}")

        if output_budget == 1024 and (
            config["merge"]["max_source_tokens"] != 31687
            or config["generation"]["do_sample"] is not False
            or config["generation"]["stop_at_eos"] is not True
        ):
            raise ValueError(
                "The 1024-token cohort's merge or generation controls differ"
            )

        replicas = receipt["worker_pool"]["replicas"]
        if (
            len(replicas) != 1
            or replicas[0]["model_identity"]["gpu_uuid"]
            != "GPU-7594cd02-558e-7301-e9fb-f2e0caee42ef"
        ):
            raise ValueError("Nebula observed GPU identity differs")

        for key, value in metrics["work"].items():
            if run[f"work_{key}"] != value:
                raise ValueError(
                    f"Nebula generated work differs: {run['run_id']}/{key}"
                )

        for key, numerator in (
            ("source_tokens_per_second", run["source_tokens"]),
            ("generated_tokens_per_second", run["work_generated_tokens"]),
            ("documents_per_second", 500),
        ):
            if not math.isclose(run[key], numerator / elapsed):
                raise ValueError(f"Nebula throughput denominator differs: {key}")

    for size, width in SHAPES:
        repetitions = [
            run
            for run in runs
            if (run["chunk_source_tokens"], run["chunk_width"]) == (size, width)
        ]
        if (
            len({run["output_hashes_sha256"] for run in repetitions}) != 1
            or any(run["rouge"] != repetitions[0]["rouge"] for run in repetitions)
            or any(
                run["work_generated_tokens"] != repetitions[0]["work_generated_tokens"]
                for run in repetitions
            )
        ):
            raise ValueError(
                "Nebula within-condition text or work is no longer identical"
            )

    requirements = json.loads((directory / "requirements.json").read_text())
    pairs = {tuple(pair) for pair in requirements["comparisons"]}
    acceptance = data["acceptance"]
    comparisons = data["quality_comparisons"]
    if (
        len(pairs) != 45
        or len(comparisons) != 45
        or pairs
        != {(pair["baseline_run"], pair["candidate_run"]) for pair in comparisons}
        or acceptance["requirements_sha256"]
        != file_sha256(directory / "requirements.json")
        or acceptance["assessed_comparisons"] != 45
        or acceptance["status"] != "inconclusive"
        or acceptance["structural_validation"] != "pass"
        or any(pair["output_preservation"] != "changed_text" for pair in comparisons)
    ):
        raise ValueError("Nebula declared output-comparison coverage differs")

    return data


def nebula_chart_data(data: dict, *, prefix: str = "B") -> dict:
    """Keep all repetitions and both arms, with explicit complete-job denominators."""
    runs = {
        (run["chunk_source_tokens"], run["chunk_width"], run["repetition"]): run
        for run in data["observations"]
    }
    charts = {}
    for identifier, field, title, units in (
        (
            "B01",
            "source_tokens_per_second",
            "Source throughput",
            "Source tokens / complete-job second",
        ),
        (
            "B02",
            "generated_tokens_per_second",
            "Generated throughput",
            "Generated tokens / complete-job second",
        ),
        (
            "B03",
            "mean_chunk_batch_width",
            "Realized chunk batch width",
            "Requests / chunk batch",
        ),
    ):
        series = []
        for arm in ("batch", "scalar") if identifier != "B03" else ("batch",):
            for repetition in (1, 2, 3):
                selected = [
                    runs[2048, width, repetition]
                    if arm == "batch"
                    else runs[2048 * width, 1, repetition]
                    for width in WIDTHS
                ]
                series.append(
                    dict(
                        name=f"{'Short batches' if arm == 'batch' else 'Long scalar'} R{repetition}",
                        arm=arm,
                        xValues=list(WIDTHS),
                        values=[run[field] for run in selected],
                    )
                )

        charts[prefix + identifier[1:]] = dict(
            title=title,
            units=units,
            categories=[],
            series=series,
            source_runs=[
                dict(campaign_id=data["campaign_id"], run_id=run["run_id"])
                for run in data["observations"]
            ],
            formula=f"Raw {field}; throughput uses complete-job time, not kernel time",
            evidence_status="33 accepted runs; 45 changed-text comparisons inconclusive",
        )
    return charts


def nebula_slide_tables(
    data: dict,
    *,
    budget: dict | None = None,
    prefix: str = "B",
) -> dict:
    """Project measured work and quality without treating timing repeats as samples."""
    rows = [
        ["S × width", "Job time (s)", "Generated tokens", "ROUGE-L", "Reserved GiB"]
    ]
    for size, width in SHAPES:
        runs = [
            run
            for run in data["observations"]
            if (run["chunk_source_tokens"], run["chunk_width"]) == (size, width)
        ]
        rows.append(
            [
                f"{size:,} × {width}",
                f"{median(run['complete_job_seconds'] for run in runs):.2f}",
                f"{runs[0]['work_generated_tokens']:,}",
                f"{runs[0]['rouge_l_f1']:.5f}",
                f"{max(run['pytorch_peak_reserved_bytes'] for run in runs) / 2**30:.2f}",
            ]
        )

    ladder = [["Short-chunk width", "Scalar source limit"]]
    ladder.extend([[str(width), f"{2048 * width:,}"] for width in WIDTHS])
    tables = {prefix + "04": rows, prefix + "05": ladder}
    if budget is not None:
        tables["B06"] = budget_stopping_table(budget)

    return tables


def plot_input_arms(axis, chart):
    """Draw each input strategy once, retaining the range of timed repetitions."""
    for arm, label, color, line, marker in (
        ("batch", "Short-chunk batching", "blue", "-", "o"),
        ("scalar", "Longer scalar chunks", "orange", "--", "^"),
    ):
        series = [row for row in chart["series"] if row["arm"] == arm]
        if not series:
            continue

        positions = series[0]["xValues"]
        values = [row["values"] for row in series]
        if len(values) == 1:
            axis.plot(
                positions, values[0], color=BRAND_COLORS[color],
                linestyle=line, marker=marker, markersize=4, label=label,
            )
        else:
            plot_observed_range(
                axis, positions, values, color=BRAND_COLORS[color],
                line=line, marker=marker, label=label,
            )


class NebulaAssets:
    """Generate report figures, tables and editable slide coordinates."""

    def __init__(self, root: Path, output: Path, *, output_budget: int = 256):
        self.root, self.output = root, output
        self.output_budget = output_budget

    def render(self) -> None:
        import matplotlib.pyplot as plt

        followup = self.output_budget == 1024
        campaign_id = FOLLOWUP_CAMPAIGN_ID if followup else CAMPAIGN_ID
        prefix = "Q" if followup else "B"
        stem = "nebula-input-shape-1024" if followup else "nebula-input-shape"
        data_name = "nebula_1024_data.json" if followup else "nebula_data.json"
        inputs = FOLLOWUP_INPUT_FILES if followup else INPUT_FILES
        data = checked_nebula(
            self.root,
            campaign_id=campaign_id,
            output_budget=self.output_budget,
        )
        budget = checked_budget_comparison(self.root)
        charts = nebula_chart_data(data, prefix=prefix)
        figure, axes = plt.subplots(1, 2, figsize=(7.1, 3.1), layout="constrained")
        for axis, identifier in zip(axes, (prefix + "01", prefix + "02"), strict=True):
            plot_input_arms(axis, charts[identifier])
            axis.set(
                xticks=WIDTHS,
                xticklabels=("2", "4", "8", "16", "24", "30"),
                xlabel="Nominal source tokens per call (×1,024)",
                ylabel=charts[identifier]["units"],
            )
            axis.set_title(charts[identifier]["title"], fontsize=10)
            axis.tick_params(labelsize=8)
            axis.xaxis.label.set_size(8)
            axis.yaxis.label.set_size(8)
            axis.grid(axis="y", alpha=0.18)

        figure.legend(
            *axes[0].get_legend_handles_labels(),
            loc="outside upper center",
            ncol=2,
            frameon=False,
            fontsize=8,
        )
        save_plot(figure, self.output, stem)

        table = [
            [
                "S × width",
                "Time (s)",
                "Speedup",
                "Generated tokens",
                "ROUGE-L",
                "Reserved GiB",
            ]
        ]
        conditions = []
        for size, width in SHAPES:
            runs = sorted(
                (
                    run
                    for run in data["observations"]
                    if (run["chunk_source_tokens"], run["chunk_width"]) == (size, width)
                ),
                key=lambda run: run["repetition"],
            )
            times = [run["complete_job_seconds"] for run in runs]
            baseline = {
                run["repetition"]: run["complete_job_seconds"]
                for run in data["observations"]
                if (run["chunk_source_tokens"], run["chunk_width"]) == (2048, 1)
            }
            speedups = [
                baseline[run["repetition"]] / run["complete_job_seconds"]
                for run in runs
            ]
            conditions.append(
                dict(
                    size=size,
                    width=width,
                    time_median=median(times),
                    time_min=min(times),
                    time_max=max(times),
                    cv_percent=100 * stdev(times) / (sum(times) / 3),
                    speedup_min=min(speedups),
                    speedup_max=max(speedups),
                )
            )
            table.append(
                [
                    f"{size:,} × {width}",
                    f"{median(times):.2f} [{min(times):.2f}, {max(times):.2f}]",
                    f"{min(speedups):.3f}–{max(speedups):.3f}",
                    str(runs[0]["work_generated_tokens"]),
                    f"{runs[0]['rouge_l_f1']:.5f}",
                    f"{max(run['pytorch_peak_reserved_bytes'] for run in runs) / 2**30:.2f}",
                ]
            )

        lines = [
            r"\begin{tabular}{rrrrrr}",
            r"\toprule",
            r"$S\times$width & Job time (s), median [min, max] & Speedup & Generated & ROUGE-L & Reserved \\",
            r" & & & tokens & F1 & (GiB) \\",
            r"\midrule",
        ]
        lines.extend(
            " & ".join(
                cell.replace("×", r"$\times$").replace("–", "--") for cell in row
            )
            + r" \\"
            for row in table[1:]
        )
        lines += [r"\bottomrule", r"\end{tabular}"]
        (self.output / "tables" / (stem + ".tex")).write_text("\n".join(lines) + "\n")
        budget_table = budget_stopping_table(budget)
        budget_lines = [
            r"\begin{tabular}{llrrr}",
            r"\toprule",
            r"Model & Source limit $\times$ width & 256 & 512 & 1,024 \\",
            r"\midrule",
        ]
        budget_lines.extend(
            " & ".join(cell.replace("×", r"$\times$") for cell in row) + r" \\"
            for row in budget_table[1:]
        )
        budget_lines.extend([r"\bottomrule", r"\end{tabular}"])
        (self.output / "tables/nebula-output-budget.tex").write_text(
            "\n".join(budget_lines) + "\n"
        )

        payload = dict(
            data,
            conditions=conditions,
            charts=charts,
            table=table,
            slide_tables=nebula_slide_tables(
                data, budget=None if followup else budget, prefix=prefix
            ),
            source_sha256={name: file_sha256(self.root / name) for name in inputs},
        )
        _write_json(self.output / "data" / data_name, payload)
