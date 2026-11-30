"""Freeze the three accepted width-15 fixed-window timings and reference outputs."""

import argparse
import csv
import hashlib
import json
from pathlib import Path

from rouge_score.rouge_scorer import RougeScorer

from spark_llm_summarization.artifacts import (
    file_sha256,
    fingerprint,
    read_json,
    write_new,
)
from spark_llm_summarization.experiments.gpu_identity import saved_pool_identity
from spark_llm_summarization.experiments.runner import load_campaign, validate_attempt
from spark_llm_summarization.measurement.summary_validation import _score_run


def prepare_reference(campaign: Path, comparison: Path) -> dict:
    """Bind compact reference evidence to the original campaign and accepted runs."""
    plan = load_campaign(campaign)
    original = read_json(comparison / "manifest.json")
    timing_path = comparison / "runs.csv"
    timing_hash = file_sha256(timing_path)
    if timing_hash != original["files"]["runs.csv"]:
        raise ValueError("The published timing CSV has changed")

    with timing_path.open(newline="") as source:
        timings = {
            row["run_id"]: row
            for row in csv.DictReader(source)
            if row["model"] == "1.5B" and row["condition_id"] == "s2048-b15"
        }

    (condition,) = [row for row in plan["conditions"] if row["id"] == "s2048-b15"]
    config = read_json(campaign / condition["config"])
    ordered = [row for row in plan["order"] if row["condition_id"] == condition["id"]]
    if len(ordered) != 3 or {row["run_id"] for row in ordered} != set(timings):
        raise ValueError("The published rows differ from the three planned timings")

    runs, output_hashes, graph_hashes, gpu_uuids = [], set(), set(), set()
    for run in ordered:
        row = timings[run["run_id"]]
        attempt = campaign / "attempts" / run["run_id"] / row["attempt"]
        result = attempt / "result"
        metrics = validate_attempt(campaign, plan, condition, attempt)
        accepted = read_json(result / "accepted.json")
        summary_hash = hashlib.sha256(
            json.dumps(accepted["summaries"], sort_keys=True).encode()
        ).hexdigest()
        seconds = metrics["complete_job_seconds"]
        if (
            seconds != float(row["complete_job_seconds"])
            or summary_hash != row["summary_set_sha256"]
        ):
            raise ValueError(f"Published timing or output changed for {run['run_id']}")

        gpu_uuids.update(
            saved_pool_identity(read_json(result / "worker-pool.json"), config).values()
        )
        output_hashes.add(summary_hash)
        graph_hashes.add(fingerprint(read_json(result / "plans.json")))
        runs.append(
            dict(
                run_id=run["run_id"],
                repetition=run["repetition"],
                complete_job_seconds=seconds,
                attempt=row["attempt"],
                accepted_sha256=file_sha256(result / "accepted.json"),
                timing_sha256=file_sha256(result / "timing.json"),
            )
        )

        if run["repetition"] == 1:
            baseline_run = dict(
                run,
                result=result.relative_to(campaign).as_posix(),
                work=metrics["work"],
            )

    if any(len(values) != 1 for values in (gpu_uuids, output_hashes, graph_hashes)):
        raise ValueError(
            "Saved repetitions have differing GPUs, graphs or summary sets"
        )

    reference_output = _score_run(
        campaign, baseline_run, RougeScorer(["rouge1", "rouge2"], use_stemmer=True), {}
    )
    return dict(
        format_version=1,
        campaign_id=plan["campaign_id"],
        source_plan_sha256=file_sha256(campaign / "plan.json"),
        published_timings_sha256=timing_hash,
        config=config,
        manifest_sha256=condition["manifest_sha256"],
        assignments_sha256=condition["assignments_sha256"],
        gpu_uuid=next(iter(gpu_uuids)),
        merge_graph_sha256=next(iter(graph_hashes)),
        summary_set_sha256=next(iter(output_hashes)),
        timings=runs,
        reference_output=reference_output,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--campaign", type=Path, required=True)
    parser.add_argument("--comparison", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    write_new(args.output, prepare_reference(args.campaign, args.comparison))


if __name__ == "__main__":
    main()
