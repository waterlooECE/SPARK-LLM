"""Reproduce the completed scalar stage diagnostics from validated local exports."""

import argparse
import csv
import hashlib
import json
from pathlib import Path
import statistics

from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure

from spark_llm_summarization.artifacts import file_sha256, read_json, write_new

PROFILES = ("low", "moderate", "high")
POLICIES = ("equal_count", "token_balanced")
EXECUTION = "spark_repartition_and_document_execution"
CAMPAIGN = None


def measurements(report):
    """Separate driver phases from native task occupancy and final-worker drain."""
    runs, workers, tasks = [], [], []

    for run in report["runs"]:
        if run["state"] != "success":
            continue

        result = CAMPAIGN / run["result"]
        metrics = read_json(result / "metrics.json")
        timing = read_json(result / "timing.json")
        config = read_json(result / "resolved-config.json")
        phases = metrics["driver_phases"]
        intervals = sorted(
            (phase["start_monotonic_ns"], phase["finish_monotonic_ns"])
            for phase in phases.values()
        )
        assert all(left[1] <= right[0] for left, right in zip(intervals, intervals[1:]))
        assert intervals[0][0] >= timing["start_monotonic_ns"]
        assert intervals[-1][1] <= timing["finish_monotonic_ns"]
        assert metrics["document_count"] == 48
        assert config["execution"]["partitions"] == 12
        assert config["batching"]["chunk_width"] == 1
        assert metrics["spark_failed_tasks"] == metrics["spark_retried_tasks"] == 0

        allocation = metrics["allocated_gpus"]
        assert len(metrics["workers"]) == allocation
        drains = sorted(
            worker["end_of_job_drain_seconds"] for worker in metrics["workers"].values()
        )
        generation = sum(
            worker["document_gpu_generation_seconds"]
            for worker in metrics["workers"].values()
        )
        assignment = phases["partition_assignment"]
        shared = dict(
            run_id=run["run_id"],
            repetition=run["repetition"],
            profile=run["profile"],
            policy=run["policy"],
            gpu_workers=allocation,
        )
        runs.append(
            dict(
                **shared,
                job_seconds=metrics["complete_job_seconds"],
                source_tokens_per_second=run["source_tokens_per_second"],
                execution_phase_seconds=phases[EXECUTION]["seconds"],
                outside_execution_seconds=(
                    metrics["complete_job_seconds"] - phases[EXECUTION]["seconds"]
                ),
                native_stage_seconds=metrics["llm_stage_seconds"],
                average_worker_drain_seconds=sum(drains) / allocation,
                final_worker_only_seconds=drains[1] if allocation > 1 else 0,
                task_max_to_median=metrics["document_partition_tasks"]["max_to_median"],
                corpus_preparation_seconds=phases["corpus_preparation"]["seconds"],
                initialization_warmup_seconds=phases[
                    "allocation_model_initialization_and_warmup"
                ]["seconds"],
                partition_assignment_ms=1000 * assignment["seconds"],
                sort_and_greedy_ms=1000
                * sum(assignment["components_seconds"].values()),
                summed_generation_seconds=generation,
                merge_generation_percent=(
                    100
                    * metrics["work_by_stage"]["merge"]["gpu_execution_seconds"]
                    / generation
                ),
                generated_tokens=metrics["work"]["generated_tokens"],
                chunk_calls=metrics["work"]["chunk_calls"],
                merge_calls=metrics["work"]["merge_calls"],
            )
        )

        for host, worker in sorted(metrics["workers"].items()):
            assert worker["gpu_sample_error_count"] == 0
            workers.append(
                dict(
                    **shared,
                    host=host,
                    task_occupancy_seconds=worker["task_occupancy_seconds"],
                    final_drain_seconds=worker["end_of_job_drain_seconds"],
                    generation_seconds=worker["document_gpu_generation_seconds"],
                    within_task_window_without_generation_seconds=worker[
                        "no_document_generation_in_task_window_seconds"
                    ],
                )
            )

        for task in metrics["document_tasks"]:
            tasks.append(
                dict(
                    **shared,
                    host=task["task"]["host"],
                    partition_id=task["partition_id"],
                    document_count=task["document_count"],
                    launch_from_stage_start_seconds=(
                        task["launch_time_ms"] - metrics["llm_stage_driver_launch_ms"]
                    )
                    / 1000,
                    duration_seconds=task["duration_seconds"],
                )
            )

    runs.sort(
        key=lambda run: (
            PROFILES.index(run["profile"]),
            run["gpu_workers"],
            run["repetition"],
            POLICIES.index(run["policy"]),
        )
    )
    keys = {
        (run["profile"], run["gpu_workers"], run["repetition"], run["policy"])
        for run in runs
    }
    assert len(runs) == len(keys) == 54
    assert {run["repetition"] for run in runs} == {1, 2, 3}
    return runs, workers, tasks


def write_csv(path, rows):
    with path.open("x", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def stats(values):
    return dict(
        n=len(values),
        median=statistics.median(values),
        minimum=min(values),
        maximum=max(values),
        sample_stdev=statistics.stdev(values),
    )


def contrasts(runs):
    indexed = {
        (run["profile"], run["policy"], run["gpu_workers"], run["repetition"]): run
        for run in runs
    }
    pairs, scaling, conditions = [], [], []
    for profile in PROFILES:
        for allocation in (1, 2, 3):
            for repetition in (1, 2, 3):
                equal_count, balanced = (
                    indexed[profile, policy, allocation, repetition]
                    for policy in POLICIES
                )
                pairs.append(
                    dict(
                        profile=profile,
                        gpu_workers=allocation,
                        repetition=repetition,
                        equal_count_run=equal_count["run_id"],
                        token_balanced_run=balanced["run_id"],
                        seconds_saved=equal_count["job_seconds"]
                        - balanced["job_seconds"],
                        percent_time_saved=100
                        * (1 - balanced["job_seconds"] / equal_count["job_seconds"]),
                        execution_seconds_saved=equal_count["execution_phase_seconds"]
                        - balanced["execution_phase_seconds"],
                        outside_execution_seconds_saved=equal_count[
                            "outside_execution_seconds"
                        ]
                        - balanced["outside_execution_seconds"],
                    )
                )
            for policy in POLICIES:
                selected = [
                    indexed[profile, policy, allocation, repetition]
                    for repetition in (1, 2, 3)
                ]
                values = [run["job_seconds"] for run in selected]
                summary = stats(values)
                conditions.append(
                    dict(
                        profile=profile,
                        policy=policy,
                        gpu_workers=allocation,
                        run_ids=";".join(run["run_id"] for run in selected),
                        **summary,
                        range_percent=100
                        * (max(values) - min(values))
                        / statistics.median(values),
                    )
                )
                for run in selected:
                    baseline = indexed[profile, policy, 1, run["repetition"]]
                    scaling.append(
                        dict(
                            profile=profile,
                            policy=policy,
                            gpu_workers=allocation,
                            repetition=run["repetition"],
                            run_id=run["run_id"],
                            baseline_run=baseline["run_id"],
                            speedup=baseline["job_seconds"] / run["job_seconds"],
                            efficiency=baseline["job_seconds"]
                            / run["job_seconds"]
                            / allocation,
                        )
                    )
    return (
        pairs,
        scaling,
        sorted(conditions, key=lambda row: row["range_percent"], reverse=True),
    )


def plots(output, pairs, runs):
    import matplotlib

    matplotlib.rcParams.update({"font.size": 12})
    figure = Figure(figsize=(10, 4.8), layout="constrained")
    FigureCanvasAgg(figure)
    axis = figure.subplots()
    for repetition, offset, color in [
        (1, -0.13, "#545b66"),
        (2, 0, "#126e82"),
        (3, 0.13, "#b05c17"),
    ]:
        selected = [pair for pair in pairs if pair["repetition"] == repetition]
        axis.scatter(
            [i + offset for i in range(9)],
            [pair["percent_time_saved"] for pair in selected],
            color=color,
            label=f"Repetition {repetition}",
        )
    axis.axhline(0, color="black", linewidth=0.8)
    axis.set_xticks(
        range(9),
        [
            f"{profile}\n{allocation} GPU"
            for profile in PROFILES
            for allocation in (1, 2, 3)
        ],
    )
    axis.set_ylabel("Complete-job time saved by token balancing (%)")
    axis.set_title("Paired policy effects across three repetitions")
    axis.legend()
    axis.grid(axis="y", alpha=0.2)
    for extension in ["png", "pdf"]:
        figure.savefig(
            output / f"paired-effects.{extension}",
            dpi=180,
            metadata={"CreationDate": None, "ModDate": None}
            if extension == "pdf"
            else {"Software": "Scalar study analysis"},
        )

    figure = Figure(figsize=(7.5, 3.8), layout="constrained")
    FigureCanvasAgg(figure)
    axis = figure.subplots()
    for offset, policy, color in [
        (-0.18, "equal_count", "#545b66"),
        (0.18, "token_balanced", "#126e82"),
    ]:
        values = [
            next(
                run["final_worker_only_seconds"]
                for run in runs
                if run["profile"] == "high"
                and run["gpu_workers"] == 3
                and run["policy"] == policy
                and run["repetition"] == rep
            )
            for rep in (1, 2, 3)
        ]
        axis.bar(
            [rep + offset for rep in (1, 2, 3)],
            values,
            width=0.32,
            color=color,
            label="Equal count" if policy == "equal_count" else "Token balanced",
        )
    axis.set_xticks((1, 2, 3), ("Repetition 1", "Repetition 2", "Repetition 3"))
    axis.set_ylabel("Final-worker-only interval (s)")
    axis.set_title("High variability on three GPUs")
    axis.legend()
    axis.grid(axis="y", alpha=0.2)
    for extension in ["png", "pdf"]:
        figure.savefig(
            output / f"worker-tail.{extension}",
            dpi=180,
            metadata={"CreationDate": None, "ModDate": None}
            if extension == "pdf"
            else {"Software": "Scalar study analysis"},
        )


def main():
    global CAMPAIGN
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parent)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    root = args.root.resolve()
    CAMPAIGN = root / "evidence/principal"
    output = args.output or root / "diagnostics"
    report = read_json(root / "export/campaign-summary.json")
    quality = read_json(root / "quality/quality-report.json")
    assert report["run_states"] == {"success": 54, "pending": 18}
    assert report["attempt_states"] == {"success": 54}
    assert quality["acceptance"]["status"] == "pass"
    assert (
        quality["acceptance"]["required_comparisons"]
        == quality["acceptance"]["assessed_comparisons"]
        == 63
    )
    inputs = read_json(root / "export/provenance.json")["input_files"]
    quality_inputs = read_json(root / "quality/provenance.json")["input_files"]
    assert inputs == {
        name: sha
        for name, sha in quality_inputs.items()
        if not name.startswith("reports/")
    }
    runs, workers, tasks = measurements(report)
    pairs, scaling, conditions = contrasts(runs)
    raw_runs = {
        run["run_id"]: run for run in report["runs"] if run["state"] == "success"
    }
    scored = {run["run_id"]: run for run in quality["runs"]}
    observations = []
    for run in runs:
        raw = raw_runs[run["run_id"]]
        result = CAMPAIGN / raw["result"]
        metrics = read_json(result / "metrics.json")
        timing = read_json(result / "timing.json")
        records = read_json(result / "worker-pool.json")["replicas"]
        for replica in records:
            assert replica["model_identity"]["model_load_count"] == 1
        summary_hash = hashlib.sha256(
            json.dumps(raw["output_hashes"], sort_keys=True).encode()
        ).hexdigest()
        observations.append(
            dict(
                **{
                    key: run[key]
                    for key in [
                        "run_id",
                        "profile",
                        "policy",
                        "gpu_workers",
                        "repetition",
                    ]
                },
                condition_id=raw["condition_id"],
                order_index=raw["order_index"],
                document_count=metrics["document_count"],
                source_tokens=metrics["source_tokens"],
                complete_job_seconds=run["job_seconds"],
                **{
                    key: raw[key]
                    for key in [
                        "documents_per_second",
                        "source_tokens_per_second",
                        "documents_per_allocated_gpu_hour",
                        "rouge_l_f1",
                    ]
                },
                rouge1_f1=scored[run["run_id"]]["mean"]["rouge1"]["fmeasure"],
                rouge2_f1=scored[run["run_id"]]["mean"]["rouge2"]["fmeasure"],
                **{
                    key: run[key]
                    for key in [
                        "chunk_calls",
                        "merge_calls",
                        "generated_tokens",
                        "execution_phase_seconds",
                        "outside_execution_seconds",
                        "initialization_warmup_seconds",
                        "corpus_preparation_seconds",
                        "partition_assignment_ms",
                        "summed_generation_seconds",
                        "merge_generation_percent",
                        "average_worker_drain_seconds",
                        "final_worker_only_seconds",
                        "task_max_to_median",
                    ]
                },
                peak_device_memory_bytes=max(
                    worker["sampled_device_memory_peak_bytes"]
                    for worker in metrics["workers"].values()
                ),
                spark_failed_tasks=metrics["spark_failed_tasks"],
                spark_retried_tasks=metrics["spark_retried_tasks"],
                gpu_sample_errors=sum(
                    worker["gpu_sample_error_count"]
                    for worker in metrics["workers"].values()
                ),
                start_wall_time_ns=timing["start_wall_time_ns"],
                summary_set_sha256=summary_hash,
            )
        )
    output.mkdir()
    for name, rows in [
        ("runs", observations),
        ("paired-comparisons", pairs),
        ("strong-scaling", scaling),
        ("conditions", conditions),
        ("workers", workers),
        ("tasks", tasks),
    ]:
        write_csv(output / (name + ".csv"), rows)
    plots(output, pairs, runs)
    review = []
    for condition in conditions[:3]:
        review.append(
            dict(
                kind="condition_range",
                **condition,
                decision="review_optional_no_exclusion",
            )
        )
    sign_changes = []
    for profile in PROFILES:
        for allocation in (1, 2, 3):
            selected = [
                pair
                for pair in pairs
                if pair["profile"] == profile and pair["gpu_workers"] == allocation
            ]
            values = [pair["percent_time_saved"] for pair in selected]
            if min(values) < 0 < max(values):
                sign_changes.append(
                    dict(
                        profile=profile,
                        gpu_workers=allocation,
                        effects=values,
                        baseline_runs=[pair["equal_count_run"] for pair in selected],
                        candidate_runs=[
                            pair["token_balanced_run"] for pair in selected
                        ],
                        decision="small_or_variable_effect_no_exclusion",
                    )
                )
    probes = [
        read_json(path)
        for path in (root / "evidence/control-evidence").glob("*ecetesla*.json")
    ]
    assert all(not probe["gpu_applications"] for probe in probes)
    assert all(not probe.get("active_applications", []) for probe in probes)
    for probe in probes:
        assert all(
            worker["state"] == "ALIVE" and worker["coresused"] == 0
            for worker in probe.get("workers", [])
        )
    analysis = dict(
        campaign_id=report["campaign_id"],
        stage="length-scaling",
        runs=54,
        conditions=18,
        repetitions=[1, 2, 3],
        observations=observations,
        paired_comparisons=pairs,
        strong_scaling=scaling,
        condition_variation=conditions,
        review_candidates=review,
        sign_changes=sign_changes,
        required_reruns=[],
        failures=[],
        exclusions=[],
        review_method="Exploratory ranking of the three widest within-condition ranges and all sign-changing policy contrasts. Timing does not cause exclusion. No statistical outlier test is claimed.",
        pre_run_probes=dict(
            records=len(probes),
            run_coverage=len(probes) // 3,
            maximum_one_minute_load=max(probe["load_average"][0] for probe in probes),
            busy_gpus=0,
            busy_spark_applications=0,
        ),
        quality=dict(
            required_pairs=63,
            passed_pairs=63,
            unique_triples=quality["metrics"][
                "unique_source_reference_summary_triples"
            ],
        ),
        ranges={
            key: stats([run[key] for run in runs])
            for key in [
                "outside_execution_seconds",
                "initialization_warmup_seconds",
                "corpus_preparation_seconds",
                "partition_assignment_ms",
                "merge_generation_percent",
            ]
        },
    )
    write_new(output / "analysis.json", analysis)
    for name, expected in inputs.items():
        assert file_sha256(CAMPAIGN / name) == expected, name
    write_new(
        output / "provenance.json",
        dict(
            input_files=inputs,
            inputs_unchanged=True,
            script_sha256=file_sha256(Path(__file__)),
            selection_sha256=file_sha256(root / "evidence/selection.json"),
            quality_report_sha256=file_sha256(root / "quality/quality-report.json"),
            output_files={
                path.name: file_sha256(path)
                for path in sorted(output.iterdir())
                if path.is_file()
            },
        ),
    )
    print("SCALAR_ANALYSIS_READY", output)


if __name__ == "__main__":
    main()
