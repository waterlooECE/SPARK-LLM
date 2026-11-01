"""Derive native stage diagnostics from the stopped execution-policy checkpoint."""

import argparse
import hashlib
import json
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--campaign", type=Path, required=True)
    parser.add_argument("--quality", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    summary = json.loads((args.campaign / "reports/summary.json").read_text())
    quality = json.loads((args.quality / "quality-report.json").read_text())
    if not summary["complete"] or summary["run_states"] != {"success": 6}:
        raise ValueError("Use the completed six-run campaign")

    if quality["acceptance"]["status"] != "pass":
        raise ValueError("The three declared output comparisons must pass")

    inputs = {}
    observations = []
    for run in summary["runs"]:
        relative = run["result"] + "/metrics.json"
        raw = (args.campaign / relative).read_bytes()
        inputs[relative] = hashlib.sha256(raw).hexdigest()
        metrics = json.loads(raw)
        if metrics["spark_failed_tasks"] or metrics["spark_retried_tasks"]:
            raise ValueError("Inspect failed/retried native tasks before publication")

        if any(
            worker["gpu_sample_error_count"] for worker in metrics["workers"].values()
        ):
            raise ValueError("Inspect incomplete GPU sampling")

        phases = {}
        for phase in metrics["task_statistics_by_phase"]:
            tasks = [
                task for task in metrics["document_tasks"] if task["phase"] == phase
            ]
            finishes = {}
            for task in tasks:
                host = task["task"]["host"]
                finishes[host] = max(finishes.get(host, 0), task["finish_time_ms"])
            ordered = sorted(finishes.values())
            phases[phase] = dict(
                **metrics["task_statistics_by_phase"][phase],
                native_span_seconds=(
                    ordered[-1] - min(task["launch_time_ms"] for task in tasks)
                )
                / 1000,
                final_worker_only_seconds=(ordered[-1] - ordered[-2]) / 1000,
            )

        execution = metrics["driver_phases"][
            "spark_repartition_and_document_execution"
        ]["seconds"]
        observations.append(
            dict(
                run_id=run["run_id"],
                repetition=run["repetition"],
                mode=metrics["scheduling_mode"],
                complete_job_seconds=metrics["complete_job_seconds"],
                outside_execution_seconds=metrics["complete_job_seconds"] - execution,
                work=metrics["work"],
                phases=phases,
                native_execution_stages=run["execution_policy_evidence"][
                    "native_execution_stages"
                ],
            )
        )

    result = dict(
        campaign_id=summary["campaign_id"],
        observations=observations,
        required_output_pairs=quality["acceptance"]["required_comparisons"],
        output_preservation=quality["acceptance"]["status"],
        input_metrics_sha256=inputs,
        interpretation="Stage-specific final-worker-only intervals use driver-clock native task finishes. Stages contain different work. Intervals are not physical GPU idle time and are not added to wall time.",
    )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x") as stream:
        json.dump(result, stream, indent=2, sort_keys=True)
        stream.write("\n")


if __name__ == "__main__":
    main()
