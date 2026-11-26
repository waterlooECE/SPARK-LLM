"""Review completed compute-placement runs using the shared offline diagnostics."""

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
from spark_llm_summarization.experiments.study_diagnostics import (
    checked_inputs,
    condition_statistics,
    matched_effects,
    run_observation,
)


CAMPAIGN = "estimated-compute"


def analyze_compute_policy(root: Path, output: Path) -> dict:
    """Validate matched A/B/C evidence and retain all timings without exclusions."""
    root, output = Path(root).resolve(), Path(output).resolve()
    if output.exists() or output.is_relative_to(root / "evidence"):
        raise ValueError("Use a new analysis directory outside the retained evidence")

    report, quality, provenance = checked_inputs(root, CAMPAIGN)
    acceptance = quality["acceptance"]
    if (
        acceptance["status"] != "pass"
        or acceptance["required_comparisons"] != 9
        or len(report["runs"]) != 9
        or len(report["attempts"]) != 9
    ):
        raise ValueError("The selected A/B/C study needs nine accepted runs and pairs")

    scores = {run["run_id"]: run for run in quality["runs"]}
    observations = []
    campaign = root / "evidence" / CAMPAIGN
    for run in report["runs"]:
        score = dict(scores[run["run_id"]], campaign_id=quality["campaign_id"])
        observation = run_observation(campaign, run, score)
        metrics = read_json(campaign / run["result"] / "metrics.json")
        assignment = metrics["driver_phases"]["partition_assignment"]
        observation["assignment_components_seconds"] = assignment.get(
            "components_seconds", {}
        )
        observations.append(observation)

    expected = {
        (policy, repetition)
        for policy in ("equal_count", "token_balanced", "estimated_compute")
        for repetition in (1, 2, 3)
    }
    observed = {(run["policy"], run["repetition"]) for run in observations}
    if observed != expected:
        raise ValueError("A/B/C conditions must each contain repetitions 1, 2 and 3")

    fixed = (
        "source_tokens",
        "document_count",
        "gpu_workers",
        "partitions",
        "chunk_width",
        "chunk_calls",
        "merge_calls",
        "generated_tokens",
        "summary_set_sha256",
    )
    if any(len({run[key] for run in observations}) != 1 for key in fixed):
        raise ValueError("A/B/C runs change fixed workload, execution or output work")

    effects = [
        matched_effects(observations, baseline, "estimated-compute")
        for baseline in ("equal-count", "token-balanced")
    ]
    data = dict(
        format_version=1,
        campaign_id=report["campaign_id"],
        accepted_runs=len(observations),
        required_output_pairs=acceptance["required_comparisons"],
        output_preservation=acceptance["status"],
        observations=observations,
        comparisons=effects,
        condition_review=condition_statistics(observations),
        required_reruns=[],
        exclusions=[],
        interpretation="All accepted timings retained. Descriptive ranges do not identify contamination or establish statistical significance. Identical text establishes relative preservation, not factual accuracy.",
    )
    output.mkdir(parents=True)
    save_source_snapshot(output)
    entrypoint = (
        Path(__file__).resolve().parents[3] / "scripts/analyze_compute_policy.py"
    )
    shutil.copyfile(entrypoint, output / "source/scripts/analyze_compute_policy.py")
    write_new(output / "analysis.json", data)

    for name, rows in (
        ("runs", observations),
        ("rerun-review", data["condition_review"]),
    ):
        with (output / f"{name}.csv").open("x", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(
                {
                    key: json.dumps(value, sort_keys=True)
                    if isinstance(value, (dict, list))
                    else value
                    for key, value in row.items()
                }
                for row in rows
            )

    for name, expected_hash in provenance["input_files"].items():
        if file_sha256(campaign / name) != expected_hash:
            raise ValueError(f"Input changed during diagnostics: {name}")

    write_new(
        output / "provenance.json",
        dict(
            input_files=provenance["input_files"],
            quality_report_sha256=file_sha256(
                root / f"{CAMPAIGN}-quality/quality-report.json"
            ),
            source_sha256=file_sha256(Path(__file__)),
            output_files={
                path.name: file_sha256(path)
                for path in sorted(output.iterdir())
                if path.is_file()
            },
        ),
    )
    return data
