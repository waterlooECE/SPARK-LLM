"""Offline review of chunk-size evidence, retaining explicitly deferred cells."""

import csv
import json
from pathlib import Path
import shutil

from spark_llm_summarization.artifacts import (
    file_sha256,
    read_json,
    save_source_snapshot,
    write_new,
)
from .study_diagnostics import condition_statistics, run_observation


def validate_comparisons(report: dict, quality: dict, deferrals: dict) -> None:
    """Require every planned pair, allowing missing partners only in reviewed cells."""
    identifiers = {
        report["campaign_id"],
        quality["campaign_id"],
        deferrals["campaign_id"],
    }
    if len(identifiers) != 1 or report["purpose"] != "benchmark":
        raise ValueError("Review inputs must describe the same benchmark campaign")

    runs = {run["run_id"]: run for run in report["runs"]}
    if len(runs) != len(report["runs"]) or len(runs) != quality["planned_runs"]:
        raise ValueError("The review must retain every distinct planned run")

    deferred = {item["condition_id"] for item in deferrals["conditions"]}
    unavailable = {
        identifier for identifier, run in runs.items() if run["state"] != "success"
    }
    if {runs[identifier]["condition_id"] for identifier in unavailable} != deferred:
        raise ValueError("Unavailable runs must match the explicit deferral review")

    acceptance = quality["acceptance"]
    decisions = acceptance["comparisons"]
    assessed = {
        (pair["baseline_run"], pair["candidate_run"]) for pair in quality["comparisons"]
    }
    declared = [(pair["baseline_run"], pair["candidate_run"]) for pair in decisions]
    if (
        len(declared) != len(set(declared))
        or len(declared) != acceptance["required_comparisons"]
        or len(assessed) != acceptance["assessed_comparisons"]
        or len(assessed) != len(quality["comparisons"])
    ):
        raise ValueError("Required and assessed comparison counts are inconsistent")

    expected_assessed = set()
    for pair, decision in zip(declared, decisions, strict=True):
        if not set(pair) <= runs.keys():
            raise ValueError("A required comparison names an unknown run")

        if set(pair) & unavailable:
            if (
                decision["status"] != "fail"
                or decision["relative_output_preservation"] != "not_assessed"
            ):
                raise ValueError("Missing partners must remain failed and unassessed")
        else:
            expected_assessed.add(pair)
            if decision["structural_validation"] != "pass":
                raise ValueError("An available comparison failed structural validation")

    if assessed != expected_assessed:
        raise ValueError("Available partners must all be assessed, without extra pairs")

    accepted = {
        identifier for identifier, run in runs.items() if run["state"] == "success"
    }
    if {run["run_id"] for run in quality["runs"]} != accepted:
        raise ValueError("Quality scoring must cover exactly the accepted runs")

    if unavailable and (report["complete"] or acceptance["status"] != "fail"):
        raise ValueError("Deferred evidence cannot be reported as a complete pass")


def checked_inputs(root: Path, deferral_path: Path) -> tuple[dict, dict, dict]:
    """Verify frozen export/quality hashes before using an incomplete campaign."""
    export = root / "chunk-size-export"
    quality_directory = root / "chunk-size-quality"
    provenance = read_json(export / "provenance.json")
    quality_provenance = read_json(quality_directory / "provenance.json")
    report = read_json(export / "campaign-summary.json")
    quality = read_json(quality_directory / "quality-report.json")
    deferrals = read_json(deferral_path)
    validate_comparisons(report, quality, deferrals)

    quality_inputs = {
        name: digest
        for name, digest in quality_provenance["input_files"].items()
        if not name.startswith("reports/")
    }
    if (
        provenance["input_files"] != quality_inputs
        or provenance["campaign_id"] != report["campaign_id"]
        or quality_provenance["campaign_id"] != report["campaign_id"]
    ):
        raise ValueError("Performance and quality used different campaign evidence")

    for directory, manifest in (
        (export, provenance),
        (quality_directory, quality_provenance),
    ):
        for name, expected in manifest["output_files"].items():
            if file_sha256(directory / name) != expected:
                raise ValueError(f"Altered analysis output: {name}")

    for name, expected in provenance["input_files"].items():
        if file_sha256(root / "evidence/chunk-size" / name) != expected:
            raise ValueError(f"Altered raw input: {name}")

    for item in deferrals["evidence"]:
        if file_sha256(deferral_path.parent / item["path"]) != item["sha256"]:
            raise ValueError("Altered supporting deferral evidence")

    return report, quality, provenance


def analyze_chunk_sizes(root: Path, deferrals: Path, output: Path) -> dict:
    """Join validated runs, matched effects and quality without imputing OOM cells."""
    root, output = Path(root).resolve(), Path(output).resolve()
    if output.exists() or output.is_relative_to(root / "evidence"):
        raise ValueError("Use a new analysis directory outside retained evidence")

    report, quality, provenance = checked_inputs(root, deferrals)
    campaign = root / "evidence/chunk-size"
    scores = {run["run_id"]: run for run in quality["runs"]}
    observations = []
    for run in report["runs"]:
        if run["state"] != "success":
            continue

        score = dict(scores[run["run_id"]], campaign_id=quality["campaign_id"])
        observation = run_observation(campaign, run, score)
        config = read_json(campaign / run["result"] / "resolved-config.json")
        observation["chunk_source_tokens"] = config["chunking"]["max_source_tokens"]
        observation["plan_sha256"] = run["plan_sha256"]
        for field in ("pytorch_peak_allocated_bytes", "pytorch_peak_reserved_bytes"):
            observation[field] = max(
                worker[field] for worker in run["worker_memory_peaks"].values()
            )
        observations.append(observation)

    comparison = report["chunk_size_batching"]
    if len(comparison) != 1:
        raise ValueError("Review one declared chunk-size/batching study at a time")

    data = dict(
        format_version=1,
        campaign_id=report["campaign_id"],
        complete=report["complete"],
        run_states=report["run_states"],
        attempt_states=report["attempt_states"],
        unavailable_runs=[r for r in report["runs"] if r["state"] != "success"],
        observations=observations,
        comparisons=comparison[0],
        acceptance=quality["acceptance"],
        quality_comparisons=[
            {key: value for key, value in pair.items() if key != "per_document"}
            for pair in quality["comparisons"]
        ],
        condition_review=condition_statistics(observations),
        exclusions=[],
        required_reruns=[],
        interpretation="All accepted timings retained. Chunk size changes the processing graph and generated work. Changed text leaves relative quality preservation inconclusive; ROUGE is reference overlap, not factual accuracy. Deferred cells remain unavailable.",
    )
    output.mkdir(parents=True)
    save_source_snapshot(output)
    shutil.copyfile(
        Path(__file__).resolve().parents[3] / "scripts/analyze_chunk_sizes.py",
        output / "source/scripts/analyze_chunk_sizes.py",
    )
    write_new(output / "analysis.json", data)
    with (output / "runs.csv").open("x", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(observations[0]))
        writer.writeheader()
        writer.writerows(
            {
                key: json.dumps(value) if isinstance(value, (dict, list)) else value
                for key, value in run.items()
            }
            for run in observations
        )

    for name, expected in provenance["input_files"].items():
        if file_sha256(campaign / name) != expected:
            raise ValueError(f"Input changed during review: {name}")

    write_new(
        output / "provenance.json",
        dict(
            input_files=provenance["input_files"],
            quality_report_sha256=file_sha256(
                root / "chunk-size-quality/quality-report.json"
            ),
            deferral_review_sha256=file_sha256(deferrals),
            source_sha256=file_sha256(Path(__file__)),
            output_files={
                name: file_sha256(output / name)
                for name in ("analysis.json", "runs.csv")
            },
        ),
    )
    return data
