"""Derive workload-size and weak-scaling findings from validated local exports."""

import argparse
from collections import defaultdict
import csv
import hashlib
import json
from pathlib import Path
from statistics import mean, median, stdev


def read(path):
    return json.loads(path.read_text())


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def describe(values):
    return dict(
        n=len(values),
        median=median(values),
        minimum=min(values),
        maximum=max(values),
        sample_stdev=stdev(values) if len(values) > 1 else 0,
    )


def write_csv(path, rows):
    keys = list(dict.fromkeys(key for row in rows for key in row))
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=keys)
        writer.writeheader()
        for row in rows:
            writer.writerow(
                {
                    key: json.dumps(value, sort_keys=True)
                    if isinstance(value, (dict, list))
                    else value
                    for key, value in row.items()
                }
            )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--campaign", type=Path, required=True)
    parser.add_argument("--export", type=Path, required=True)
    parser.add_argument("--quality", type=Path, required=True)
    parser.add_argument("--control", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(exist_ok=False)
    plan, exported = (
        read(args.campaign / "plan.json"),
        read(args.export / "plot-data.json"),
    )
    report, quality = (
        read(args.export / "campaign-summary.json"),
        read(args.quality / "quality-report.json"),
    )
    assert plan["campaign_id"] == exported["campaign_id"] == quality["campaign_id"]
    assert exported["complete"] and report["complete"] and quality["campaign_complete"]
    assert quality["acceptance"]["status"] == "pass"
    assert (
        quality["acceptance"]["required_comparisons"]
        == quality["acceptance"]["assessed_comparisons"]
        == 15
    )
    assert len(exported["runs"]) == 30 and len(plan["conditions"]) == 10
    assert report["run_states"] == {"success": 30}
    conditions = {condition["id"]: condition for condition in plan["conditions"]}
    scored_runs = {run["run_id"]: run for run in quality["runs"]}
    rows, workloads, output_sets, run_register = [], {}, {}, []
    probes = [read(path) for path in args.control.glob("*pool-check*.json")]
    probes_by_run = defaultdict(list)
    probes = [
        probe for probe in probes if probe.get("campaign_id") == plan["campaign_id"]
    ]
    for probe in probes:
        probes_by_run[probe["run_id"]].append(probe)

    for run in exported["runs"]:
        assert run["state"] == "success"
        condition = conditions[run["condition_id"]]
        result = args.campaign / run["result"]
        timing, metrics, config = [
            read(result / name)
            for name in ("timing.json", "metrics.json", "resolved-config.json")
        ]
        assert (
            run["complete_job_seconds"]
            == timing["complete_job_seconds"]
            == metrics["complete_job_seconds"]
        )
        assert (
            abs(
                (timing["finish_monotonic_ns"] - timing["start_monotonic_ns"]) / 1e9
                - timing["complete_job_seconds"]
            )
            < 1e-8
        )
        assert metrics["spark_failed_tasks"] == metrics["spark_retried_tasks"] == 0
        assert len(metrics["model_initialization"]) == run["gpu_workers"]
        assert all(
            identity["model_load_count"] == 1
            for identity in metrics["model_initialization"]
        )
        assert all(
            worker["gpu_sample_error_count"] == 0
            for worker in metrics["workers"].values()
        )
        assert (
            config["batching"]["chunk_width"] == config["batching"]["merge_width"] == 1
        )
        assert config["model"]["weight_format"] == "fp16"
        assert probes_by_run[run["run_id"]]
        manifest = read(args.campaign / condition["manifest"])
        count, workers = condition["document_count"], run["gpu_workers"]
        work = metrics["work_by_stage"]
        drains = sorted(
            worker["end_of_job_drain_seconds"] for worker in metrics["workers"].values()
        )
        phases = timing["phases"]
        execution = phases["spark_repartition_and_document_execution"]["seconds"]
        assignment = phases["partition_assignment"]
        row = dict(
            campaign_id=plan["campaign_id"],
            run_id=run["run_id"],
            condition_id=run["condition_id"],
            repetition=run["repetition"],
            order_index=run["order_index"],
            policy=run["policy"],
            document_count=count,
            gpu_workers=workers,
            partitions=run["partitions"],
            chunk_width=1,
            complete_job_seconds=timing["complete_job_seconds"],
            source_tokens=condition["source_tokens"],
            generated_tokens=metrics["work"]["generated_tokens"],
            chunk_calls=metrics["work"]["chunk_calls"],
            merge_calls=metrics["work"]["merge_calls"],
            execution_seconds=execution,
            outside_execution_seconds=timing["complete_job_seconds"] - execution,
            initialization_seconds=phases["allocation_model_initialization_and_warmup"][
                "seconds"
            ],
            corpus_preparation_seconds=phases["corpus_preparation"]["seconds"],
            assignment_ms=assignment["seconds"] * 1000,
            sort_ms=assignment.get("components_seconds", {}).get("sort_seconds", 0)
            * 1000,
            greedy_assignment_ms=assignment.get("components_seconds", {}).get(
                "greedy_assignment_seconds", 0
            )
            * 1000,
            final_worker_only_seconds=drains[1] if len(drains) > 1 else 0,
            average_worker_drain_seconds=mean(drains),
            summed_generation_seconds=sum(
                stage["generate_timer_seconds"] for stage in work.values()
            ),
            merge_generation_percent=100
            * work["merge"]["generate_timer_seconds"]
            / sum(stage["generate_timer_seconds"] for stage in work.values()),
            reports_per_second=count / timing["complete_job_seconds"],
            task_max_to_median=metrics["task_statistics_by_phase"]["document"][
                "max_to_median"
            ],
            start_wall_time_ns=timing["start_wall_time_ns"],
            selected_attempt=Path(run["result"]).parts[2],
            linked_probe_count=len(probes_by_run[run["run_id"]]),
        )
        assert scored_runs[run["run_id"]]["document_count"] == count
        output_sets[run["run_id"]] = {
            record["document_id"]: record["summary_sha256"]
            for record in scored_runs[run["run_id"]]["per_document"]
        }
        rows.append(row)
        register = {
            key: row[key]
            for key in (
                "campaign_id",
                "run_id",
                "condition_id",
                "repetition",
                "document_count",
                "gpu_workers",
                "partitions",
                "policy",
                "complete_job_seconds",
            )
        }
        register.update(
            source_archive="evidence/workload-scaling/campaign.tar.gz",
            timing_member="results/" + run["result"] + "/timing.json",
            config_member="results/" + run["result"] + "/resolved-config.json",
        )
        run_register.append(register)
        workloads[str(count)] = dict(
            manifest_sha256=condition["manifest_sha256"],
            manifest_member="results/" + condition["manifest"],
            family_id=manifest["workload_family"]["id"],
            statistics=manifest["statistics"],
            chunk_calls=row["chunk_calls"],
            merge_calls=row["merge_calls"],
            source_ids=[document["document_id"] for document in manifest["documents"]],
            source_hashes=[
                document["text_sha256"] for document in manifest["documents"]
            ],
        )

    by_condition = defaultdict(list)
    for row in rows:
        by_condition[row["condition_id"]].append(row)
    for condition, runs in by_condition.items():
        runs.sort(key=lambda row: row["repetition"])
        assert [row["repetition"] for row in runs] == [1, 2, 3]
        assert all(
            output_sets[row["run_id"]] == output_sets[runs[0]["run_id"]] for row in runs
        )

    def select(count, policy, workers):
        selected = [
            row
            for row in rows
            if row["document_count"] == count
            and row["policy"] == policy
            and row["gpu_workers"] == workers
        ]
        return sorted(selected, key=lambda row: row["repetition"])

    pairs = []
    for count in (16, 32, 48):
        for equal, balanced in zip(
            select(count, "equal_count", 3),
            select(count, "token_balanced", 3),
            strict=True,
        ):
            assert equal["repetition"] == balanced["repetition"]
            assert equal["generated_tokens"] == balanced["generated_tokens"]
            assert output_sets[equal["run_id"]] == output_sets[balanced["run_id"]]
            pairs.append(
                dict(
                    document_count=count,
                    repetition=equal["repetition"],
                    equal_count_run=equal["run_id"],
                    token_balanced_run=balanced["run_id"],
                    seconds_saved=equal["complete_job_seconds"]
                    - balanced["complete_job_seconds"],
                    percent_saved=100
                    * (
                        1
                        - balanced["complete_job_seconds"]
                        / equal["complete_job_seconds"]
                    ),
                    assignment_difference_ms=balanced["assignment_ms"]
                    - equal["assignment_ms"],
                    native_tail_difference_seconds=equal["final_worker_only_seconds"]
                    - balanced["final_worker_only_seconds"],
                )
            )
    weak = []
    for policy in ("equal_count", "token_balanced"):
        for count, workers in ((16, 1), (32, 2), (48, 3)):
            for baseline, current in zip(
                select(16, policy, 1), select(count, policy, workers), strict=True
            ):
                assert baseline["repetition"] == current["repetition"]
                assert (
                    current["source_tokens"] / workers
                    == baseline["source_tokens"]
                    == 162752
                )
                assert current["partitions"] / workers == baseline["partitions"] == 4
                weak.append(
                    dict(
                        policy=policy,
                        repetition=current["repetition"],
                        gpu_workers=workers,
                        document_count=count,
                        baseline_run=baseline["run_id"],
                        run_id=current["run_id"],
                        time_ratio=current["complete_job_seconds"]
                        / baseline["complete_job_seconds"],
                        weak_time_efficiency=baseline["complete_job_seconds"]
                        / current["complete_job_seconds"],
                        generated_tokens_per_worker_ratio=current["generated_tokens"]
                        / workers
                        / baseline["generated_tokens"],
                    )
                )
    assert len(pairs) == 9 and len(weak) == 18
    for group in report["weak_scaling"]:
        for series in group["series"]:
            for original in series["repetitions"]:
                current = next(
                    row for row in weak if row["run_id"] == original["run_id"]
                )
                assert (
                    current["weak_time_efficiency"] == original["weak_time_efficiency"]
                )
    for original in report["workload_size"][0]["points"]:
        for pair in original["repetitions"]:
            current = next(
                row
                for row in pairs
                if row["equal_count_run"] == pair["equal_count_run"]
            )
            assert current["seconds_saved"] == pair["seconds_saved_including_overhead"]

    review = []
    for condition, runs in by_condition.items():
        times = [run["complete_job_seconds"] for run in runs]
        review.append(
            dict(
                condition_id=condition,
                **describe(times),
                relative_range_percent=100 * (max(times) - min(times)) / median(times),
                times=times,
                final_worker_only_seconds=[
                    run["final_worker_only_seconds"] for run in runs
                ],
            )
        )
    review.sort(key=lambda row: row["relative_range_percent"], reverse=True)
    overlap = {
        f"{a}/{b}": len(
            set(workloads[a]["source_hashes"]) & set(workloads[b]["source_hashes"])
        )
        for a, b in (("16", "32"), ("16", "48"), ("32", "48"))
    }
    payload = dict(
        format_version=1,
        campaign_id=plan["campaign_id"],
        complete=True,
        conditions=10,
        accepted_runs=30,
        document_executions=sum(row["document_count"] for row in rows),
        required_output_pairs=15,
        output_preservation="pass",
        attempt_states=report["attempt_states"],
        observations=rows,
        workloads=workloads,
        workload_overlap=overlap,
        size_pairs=pairs,
        weak_scaling=weak,
        rerun_review=review,
        selected_retry=[
            dict(run_id=row["run_id"], attempt=row["selected_attempt"])
            for row in rows
            if row["selected_attempt"] != "attempt-0001"
        ],
        linked_pre_run_checks=len(probes),
        mandatory_reruns=[],
        exclusions=[],
        source_note="Canonical timing.json fields and metrics validated by the saved exporter; no evaluation run or output was altered.",
    )
    (args.output / "analysis.json").write_text(
        json.dumps(payload, indent=2, sort_keys=True) + "\n"
    )
    for name, data in [
        ("runs", rows),
        ("run-register", run_register),
        ("size-pairs", pairs),
        ("weak-scaling", weak),
        ("rerun-review", review),
    ]:
        write_csv(args.output / (name + ".csv"), data)
    (args.output / "rerun-decision.json").write_text(
        json.dumps(
            dict(
                mandatory_reruns=[],
                exclusions=[],
                original_interrupted_attempt_retained=True,
                accepted_attempt_selection="Use the explicit successful retry, retaining the quota-interrupted attempt; do not replace valid slow measurements.",
                interpretation="Ranges are descriptive, not an outlier test or evidence of contamination.",
            ),
            indent=2,
        )
        + "\n"
    )
    sources = [
        args.campaign / "plan.json",
        args.export / "plot-data.json",
        args.export / "campaign-summary.json",
        args.quality / "quality-report.json",
        Path(__file__),
    ]
    (args.output / "provenance.json").write_text(
        json.dumps(
            dict(
                input_sha256={str(path): digest(path) for path in sources},
                output_sha256={
                    path.name: digest(path)
                    for path in args.output.iterdir()
                    if path.is_file()
                },
                local_only=True,
            ),
            indent=2,
        )
        + "\n"
    )
    print(
        json.dumps(
            dict(
                accepted_runs=len(rows),
                document_executions=payload["document_executions"],
                pairs=len(pairs),
                quality_pairs=15,
                attempt_states=report["attempt_states"],
                three_gpu_weak_efficiency={
                    policy: describe(
                        [
                            row["weak_time_efficiency"]
                            for row in weak
                            if row["gpu_workers"] == 3 and row["policy"] == policy
                        ]
                    )
                    for policy in ("equal_count", "token_balanced")
                },
                variability_review=review[:3],
            ),
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
