"""Review all completed benchmark conditions without replacing observations."""

import argparse
from collections import Counter, defaultdict
import csv
import hashlib
import json
from pathlib import Path
import re
from statistics import median, stdev
import tarfile


def read_json(path):
    return json.loads(path.read_text())


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def write_csv(path, records):
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(records[0]))
        writer.writeheader()
        for record in records:
            writer.writerow(
                {
                    key: json.dumps(value) if isinstance(value, (list, dict)) else value
                    for key, value in record.items()
                }
            )


def load_raw_runs(root, register):
    """Read authoritative artifacts once per archive and retain all attempt paths."""
    observations, attempts = [], []
    for archive_name in sorted({row["source_archive"] for row in register}):
        selected = [row for row in register if row["source_archive"] == archive_name]
        requested = {
            row["timing_member"].rsplit("/", 1)[0] + "/" + name
            for row in selected
            for name in (
                "timing.json",
                "metrics.json",
                "accepted.json",
                "resolved-config.json",
            )
        }
        artifacts, inventory = {}, defaultdict(list)
        with tarfile.open(root / archive_name, "r|gz") as archive:
            for member in archive:
                match = re.match(
                    r"results/attempts/([^/]+)/(attempt-\d+)/", member.name
                )
                if match and member.isfile():
                    inventory[match.groups()].append(member.name)
                if member.name in requested:
                    artifacts[member.name] = json.load(archive.extractfile(member))
        assert set(artifacts) == requested

        selected_attempts = {row["timing_member"].rsplit("/", 2)[0] for row in selected}
        attempts.extend(
            dict(
                source_archive=archive_name,
                run_id=run_id,
                attempt=attempt,
                file_count=len(members),
                accepted_for_analysis=f"results/attempts/{run_id}/{attempt}"
                in selected_attempts,
            )
            for (run_id, attempt), members in sorted(inventory.items())
        )
        for row in selected:
            prefix = row["timing_member"].rsplit("/", 1)[0]
            timing, metrics, accepted, config = [
                artifacts[prefix + "/" + name]
                for name in (
                    "timing.json",
                    "metrics.json",
                    "accepted.json",
                    "resolved-config.json",
                )
            ]
            assert (
                timing["complete_job_seconds"]
                == float(row["complete_job_seconds"])
                == metrics["complete_job_seconds"]
            )
            assert accepted["success"] is True
            assert (
                accepted["document_count"]
                == len(accepted["summaries"])
                == int(row["document_count"])
            )
            assert metrics["spark_failed_tasks"] == metrics["spark_retried_tasks"] == 0
            assert all(
                worker["gpu_sample_error_count"] == 0
                for worker in metrics["workers"].values()
            )
            assert len(metrics["model_initialization"]) == int(row["gpu_workers"])
            assert all(
                model["model_load_count"] == 1
                for model in metrics["model_initialization"]
            )
            assert config["execution"]["gpu_workers"] == int(row["gpu_workers"])
            assert config["execution"]["partitions"] == int(row["partitions"])
            assert config["batching"]["chunk_width"] == int(row["chunk_width"])
            assert config["model"]["weight_format"] == "fp16"

            phases = timing["phases"]
            execution = next(
                value["seconds"]
                for name, value in phases.items()
                if name.startswith("spark_repartition_and_")
            )
            drains = sorted(
                worker["end_of_job_drain_seconds"]
                for worker in metrics["workers"].values()
            )
            output_hash = hashlib.sha256(
                json.dumps(accepted["summaries"], sort_keys=True).encode()
            ).hexdigest()
            observations.append(
                dict(
                    campaign=row["campaign"],
                    campaign_id=row["campaign_id"],
                    condition_id=row["condition_id"],
                    run_id=row["run_id"],
                    repetition=int(row["repetition"]),
                    document_count=int(row["document_count"]),
                    gpu_workers=int(row["gpu_workers"]),
                    partitions=int(row["partitions"]),
                    chunk_width=int(row["chunk_width"]),
                    complete_job_seconds=timing["complete_job_seconds"],
                    execution_seconds=execution,
                    outside_execution_seconds=timing["complete_job_seconds"]
                    - execution,
                    initialization_seconds=phases[
                        "allocation_model_initialization_and_warmup"
                    ]["seconds"],
                    corpus_preparation_seconds=phases["corpus_preparation"]["seconds"],
                    assignment_ms=1000 * phases["partition_assignment"]["seconds"],
                    native_final_worker_only_seconds=drains[1]
                    if len(drains) > 1
                    else 0,
                    native_tail_scope="combined_document_tasks"
                    if config["execution"]["scheduling_mode"] == "document_owned"
                    else "whole_job_finish_not_sum_of_stage_tails",
                    generated_tokens=metrics["work"]["generated_tokens"],
                    summed_generation_seconds=sum(
                        stage["generate_timer_seconds"]
                        for stage in metrics["work_by_stage"].values()
                    ),
                    output_set_sha256=output_hash,
                    source_archive=archive_name,
                    timing_member=row["timing_member"],
                    metrics_member=prefix + "/metrics.json",
                    config_member=row["config_member"],
                )
            )
    return observations, attempts


def summarize_conditions(observations):
    """Rank observed ranges descriptively, without a significance or exclusion rule."""
    grouped = defaultdict(list)
    for observation in observations:
        grouped[(observation["campaign_id"], observation["condition_id"])].append(
            observation
        )

    conditions = []
    for (campaign, condition), runs in grouped.items():
        runs.sort(key=lambda run: run["repetition"])
        assert [run["repetition"] for run in runs] == [1, 2, 3]
        assert len({run["output_set_sha256"] for run in runs}) == 1
        times = [run["complete_job_seconds"] for run in runs]
        conditions.append(
            dict(
                campaign=runs[0]["campaign"],
                campaign_id=campaign,
                condition_id=condition,
                run_ids=[run["run_id"] for run in runs],
                complete_job_seconds=times,
                median_seconds=median(times),
                sample_stdev_seconds=stdev(times),
                relative_range_percent=100 * (max(times) - min(times)) / median(times),
                native_final_worker_only_seconds=[
                    run["native_final_worker_only_seconds"] for run in runs
                ],
                outside_execution_seconds=[
                    run["outside_execution_seconds"] for run in runs
                ],
                summed_generation_seconds=[
                    run["summed_generation_seconds"] for run in runs
                ],
                generated_tokens=[run["generated_tokens"] for run in runs],
                required_rerun=False,
                excluded=False,
            )
        )
    return sorted(
        conditions,
        key=lambda condition: condition["relative_range_percent"],
        reverse=True,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    root = args.root.resolve()
    register_path = root / "evidence/all-study-review/run-register.csv"
    with register_path.open() as stream:
        register = list(csv.DictReader(stream))
    assert (
        len(register)
        == len({(run["campaign_id"], run["run_id"]) for run in register})
        == 120
    )
    observations, attempts = load_raw_runs(root, register)
    conditions = summarize_conditions(observations)
    assert len(conditions) == 40 and len(attempts) == 121
    assert sum(attempt["accepted_for_analysis"] for attempt in attempts) == 120
    unselected = [
        attempt for attempt in attempts if not attempt["accepted_for_analysis"]
    ]
    assert (
        len(unselected) == 1
        and unselected[0]["run_id"] == "r003-n16-a-p1-b1"
        and unselected[0]["attempt"] == "attempt-0001"
    )

    main_study = read_json(root / "evidence/full-study/study.json")
    quality_reports = [
        *main_study["quality"].values(),
        read_json(root / "evidence/execution-policy/quality/quality-report.json"),
        read_json(root / "evidence/workload-scaling/quality/quality-report.json"),
    ]
    quality = [
        comparison
        for report in quality_reports
        for comparison in report["acceptance"]["comparisons"]
    ]
    assert len(quality) == 120
    assert all(comparison["structural_validation"] == "pass" for comparison in quality)
    assert Counter(
        comparison["relative_output_preservation"] for comparison in quality
    ) == {"pass": 93, "inconclusive": 27}

    phases = {
        key: dict(
            minimum=min(run[key] for run in observations),
            maximum=max(run[key] for run in observations),
        )
        for key in (
            "outside_execution_seconds",
            "initialization_seconds",
            "corpus_preparation_seconds",
            "assignment_ms",
        )
    }
    decision = dict(
        accepted_runs=120,
        conditions=40,
        repetitions=[1, 2, 3],
        retained_attempts=121,
        required_reruns=[],
        excluded_runs=[],
        launch_decision="not_started_no_required_reruns",
        resolved_interruption=unselected,
        reason="All accepted runs pass structural checks. No documented contamination or failed acceptance requires replacement. Timing variation remains evidence, not a significance test or exclusion rule.",
        optional_confirmation="If greater precision is needed, predeclare fresh randomized matched conditions with their partners and retain original observations. Do not rerun only slow A measurements.",
        quality=dict(
            structural_pass=120,
            identical_text=93,
            inconclusive_changed_text=27,
            interpretation="Different campaign comparison sets; timing repeats cannot establish semantic noninferiority for changed text.",
        ),
        stage_tail_interpretation="Native task completion intervals are not physical GPU idle time. Independent chunk/merge tails are not additive with combined document-owned tails.",
    )
    sources = [
        register_path,
        root / "evidence/full-study/study.json",
        root / "evidence/execution-policy/quality/quality-report.json",
        root / "evidence/workload-scaling/quality/quality-report.json",
    ]
    sources.extend(
        root / name for name in sorted({run["source_archive"] for run in register})
    )
    payload = dict(
        format_version=1,
        decision=decision,
        condition_review=conditions,
        phase_ranges=phases,
        observations=observations,
    )
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "review.json").write_text(
        json.dumps(payload, indent=2, sort_keys=True) + "\n"
    )
    (args.output / "rerun-decision.json").write_text(
        json.dumps(decision, indent=2) + "\n"
    )
    write_csv(args.output / "condition-review.csv", conditions)
    write_csv(args.output / "runs.csv", observations)
    write_csv(args.output / "attempts.csv", attempts)
    provenance = dict(
        input_sha256={str(path.relative_to(root)): sha256(path) for path in sources},
        analysis_source_sha256=sha256(Path(__file__)),
        output_sha256={
            path.name: sha256(path) for path in args.output.iterdir() if path.is_file()
        },
        scope="Read-only raw archive analysis; no server access or new benchmark execution.",
    )
    (args.output / "provenance.json").write_text(
        json.dumps(provenance, indent=2) + "\n"
    )
    print(
        json.dumps(
            dict(
                accepted_runs=len(observations),
                conditions=len(conditions),
                attempts=len(attempts),
                required_reruns=decision["required_reruns"],
                highest_ranges=[
                    {
                        key: condition[key]
                        for key in (
                            "condition_id",
                            "complete_job_seconds",
                            "relative_range_percent",
                        )
                    }
                    for condition in conditions[:6]
                ],
                phase_ranges=phases,
            ),
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
