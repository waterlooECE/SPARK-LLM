"""Aggregate accepted repetitions and matched policy/scaling contrasts from a campaign."""

from collections import Counter
import csv
import math
from pathlib import Path

from spark_llm_summarization.artifacts import fingerprint, json_bytes, read_json
from spark_llm_summarization.experiments.admission_window import (
    HISTORICAL_KIND,
    KIND as ADMISSION_WINDOW_KIND,
    KINDS as DOCUMENT_SCHEDULE_KINDS,
    MERGE_BATCHING_KIND,
    STREAMING_KIND,
    admission_window_evidence,
    document_schedule_reports,
    historical_streaming_performance,
)
from spark_llm_summarization.experiments.runner import (
    attempt_state,
    attempts_for,
    load_campaign,
    validate_attempt,
)
from spark_llm_summarization.experiments.comparisons import supporting_reports
from spark_llm_summarization.measurement.metrics import describe
from spark_llm_summarization.experiments.sensitivity import sensitivity_reports
from spark_llm_summarization.experiments.performance import work_aware_metrics
from spark_llm_summarization.experiments.chunk_sizes import (
    KIND as CHUNK_SIZE_KIND,
    INPUT_VOLUME_KIND,
    SCALAR_KIND,
    chunk_size_reports,
    input_volume_reports,
    scalar_size_reports,
)
from spark_llm_summarization.experiments.quantization import (
    KIND as QUANTIZATION_KIND,
    quantization_reports,
)
from spark_llm_summarization.config import weight_format
from spark_llm_summarization.experiments.execution_policy import (
    KIND as EXECUTION_POLICY_KIND,
    execution_evidence,
    execution_policy_reports,
)


def _load_run_records(directory, plan, conditions) -> tuple[list[dict], list[dict]]:
    """Validate attempts and retain every planned run and attempt state."""
    inference_conditions = {
        identifier
        for group in plan.get("comparisons", [])
        if group["kind"]
        in {
            CHUNK_SIZE_KIND,
            INPUT_VOLUME_KIND,
            SCALAR_KIND,
            QUANTIZATION_KIND,
            EXECUTION_POLICY_KIND,
        } | DOCUMENT_SCHEDULE_KINDS
        for identifier in group["conditions"]
    }
    batching_conditions = {
        identifier
        for group in plan.get("comparisons", [])
        if group["kind"]
        in {
            "batching_interaction",
            CHUNK_SIZE_KIND,
            INPUT_VOLUME_KIND,
            SCALAR_KIND,
            QUANTIZATION_KIND,
            EXECUTION_POLICY_KIND,
        } | DOCUMENT_SCHEDULE_KINDS
        for identifier in group["conditions"]
    }
    batched_partition_conditions = set()
    for group in plan.get("comparisons", []):
        if group["kind"] != "partition_count":
            continue

        for identifier in group["conditions"]:
            config = read_json(directory / conditions[identifier]["config"])
            if config["batching"]["chunk_width"] > 1:
                batched_partition_conditions.add(identifier)

    batching_conditions.update(batched_partition_conditions)
    run_records, attempt_records = [], []
    execution_conditions = {
        identifier
        for group in plan.get("comparisons", [])
        if group["kind"] == EXECUTION_POLICY_KIND
        for identifier in group["conditions"]
    }
    document_schedule_conditions = {
        identifier
        for group in plan.get("comparisons", [])
        if group["kind"] in DOCUMENT_SCHEDULE_KINDS
        for identifier in group["conditions"]
    }
    merge_batching_conditions = {
        identifier
        for group in plan.get("comparisons", [])
        if group["kind"] == MERGE_BATCHING_KIND
        for identifier in group["conditions"]
    }

    for run in plan["order"]:
        condition = conditions[run["condition_id"]]
        attempt_paths = attempts_for(directory, run["run_id"])
        for attempt in attempt_paths:
            state = attempt_state(attempt)
            attempt_record = dict(
                run_id=run["run_id"],
                attempt=attempt.name,
                state=state,
                path=str(attempt.relative_to(directory)),
            )
            for filename, key in (
                ("status.json", "status"),
                ("exclusion.json", "exclusion"),
            ):
                if (attempt / filename).exists():
                    attempt_record[key] = read_json(attempt / filename)

            attempt_records.append(attempt_record)

        run_record = dict(
            **run,
            policy=condition["policy"],
            gpu_workers=condition["gpu_workers"],
            partitions=condition["partitions"],
            profile=condition["profile"],
            attempt_count=len(attempt_paths),
            state=attempt_state(attempt_paths[-1]) if attempt_paths else "pending",
        )
        config = read_json(directory / condition["config"])

        if "weight_format" in config["model"]:
            run_record["weight_format"] = weight_format(config)

        if run_record["state"] == "success":
            try:
                attempt = attempt_paths[-1]
                metrics = validate_attempt(directory, plan, condition, attempt)
                quality, accepted, timing = (
                    read_json(attempt / "result/quality.json"),
                    read_json(attempt / "result/accepted.json"),
                    read_json(attempt / "result/timing.json"),
                )
                run_record.update(
                    result=str((attempt / "result").relative_to(directory)),
                    complete_job_seconds=metrics["complete_job_seconds"],
                    documents_per_second=metrics["documents_per_second"],
                    source_tokens_per_second=metrics["source_tokens_per_second"],
                    documents_per_allocated_gpu_hour=metrics[
                        "documents_per_allocated_gpu_hour"
                    ],
                    llm_stage_seconds=metrics["llm_stage_seconds"],
                    work=metrics["work"],
                    rouge_l_f1=quality["mean"]["fmeasure"],
                    human_review_status=quality["human_review_status"],
                    plan_sha256=fingerprint(read_json(attempt / "result/plans.json")),
                    output_hashes=accepted["summaries"],
                    driver_phases=metrics["driver_phases"],
                    start_wall_time_ns=timing["start_wall_time_ns"],
                    task_max_to_median=metrics["document_partition_tasks"][
                        "max_to_median"
                    ],
                )

                if condition["id"] in batching_conditions:
                    run_record["realized_batch_widths"] = metrics[
                        "realized_batch_widths"
                    ]

                if condition["id"] in batched_partition_conditions:
                    run_record["work_aware_performance"] = work_aware_metrics(
                        metrics, config["batching"]["chunk_width"]
                    )

                if condition["id"] in inference_conditions:
                    run_record["work_by_stage"] = metrics["work_by_stage"]
                    run_record["worker_memory_peaks"] = {
                        host: {
                            key: values[key]
                            for key in (
                                "sampled_device_memory_peak_bytes",
                                "pytorch_peak_allocated_bytes",
                                "pytorch_peak_reserved_bytes",
                            )
                        }
                        for host, values in metrics["workers"].items()
                    }

                if condition["id"] in execution_conditions:
                    run_record["execution_policy_evidence"] = execution_evidence(
                        attempt / "result", metrics
                    )

                if condition["id"] in document_schedule_conditions:
                    run_record["admission_window_evidence"] = admission_window_evidence(
                        attempt / "result",
                        merge_batching=condition["id"] in merge_batching_conditions,
                    )
            except (ValueError, KeyError, OSError, TypeError, ArithmeticError) as exc:
                run_record.update(state="invalid", error=str(exc))

        run_records.append(run_record)

    return run_records, attempt_records


def _condition_summaries(conditions, run_records, repetitions) -> dict:
    """Aggregate successful observations without dropping incomplete conditions."""
    by_condition = {}

    for identifier, condition in conditions.items():
        condition_runs = [
            run for run in run_records if run["condition_id"] == identifier
        ]
        successful_runs = [run for run in condition_runs if run["state"] == "success"]
        by_condition[identifier] = dict(
            condition=condition,
            expected_repetitions=repetitions,
            completed_repetitions=len(successful_runs),
            complete=len(successful_runs) == repetitions,
            states=dict(Counter(run["state"] for run in condition_runs)),
            statistics={
                key: describe([run[key] for run in successful_runs])
                for key in (
                    "complete_job_seconds",
                    "documents_per_second",
                    "source_tokens_per_second",
                    "documents_per_allocated_gpu_hour",
                    "llm_stage_seconds",
                    "rouge_l_f1",
                )
            },
        )

    return by_condition


def _policy_contrast(equal_count_run, token_balanced_run, repetition) -> dict:
    """Compare one accepted A/B pair using its original job timings."""
    if equal_count_run["plan_sha256"] != token_balanced_run["plan_sha256"]:
        raise ValueError("A policy pair changed the frozen processing graph")

    equal_count_seconds = equal_count_run["complete_job_seconds"]
    token_balanced_seconds = token_balanced_run["complete_job_seconds"]
    if any(
        not math.isfinite(seconds) or seconds <= 0
        for seconds in (equal_count_seconds, token_balanced_seconds)
    ):
        raise ValueError("Policy timings must be finite and positive")

    equal_count_start = equal_count_run.get("start_wall_time_ns")
    token_balanced_start = token_balanced_run.get("start_wall_time_ns")
    start_gap = (
        abs(token_balanced_start - equal_count_start) / 1e9
        if equal_count_start is not None and token_balanced_start is not None
        else None
    )

    return dict(
        repetition=repetition,
        equal_count_run=equal_count_run["run_id"],
        token_balanced_run=token_balanced_run["run_id"],
        seconds_saved=equal_count_seconds - token_balanced_seconds,
        percent_time_saved=100 * (1 - token_balanced_seconds / equal_count_seconds),
        balanced_over_equal_count_speedup=equal_count_seconds / token_balanced_seconds,
        log_time_ratio=math.log(equal_count_seconds) - math.log(token_balanced_seconds),
        equal_count_start_wall_time_ns=equal_count_start,
        token_balanced_start_wall_time_ns=token_balanced_start,
        start_gap_seconds=start_gap,
        equal_count_generated_tokens=equal_count_run["work"]["generated_tokens"],
        token_balanced_generated_tokens=token_balanced_run["work"]["generated_tokens"],
        output_hashes_equal=equal_count_run["output_hashes"]
        == token_balanced_run["output_hashes"],
        rouge_l_f1_difference=token_balanced_run["rouge_l_f1"]
        - equal_count_run["rouge_l_f1"],
    )


def _policy_repetition(records, pair_key, repetition) -> dict:
    """Index planned A/B rows without silently replacing duplicate records."""
    selected = {}
    for run in records:
        if (
            run["pair_key"] != pair_key
            or run["repetition"] != repetition
            or run["policy"] not in {"equal_count", "token_balanced"}
        ):
            continue

        if run["policy"] in selected:
            raise ValueError("Duplicate policy record in a matched repetition")

        selected[run["policy"]] = run

    if set(selected) != {"equal_count", "token_balanced"}:
        raise ValueError("A policy comparison is missing a planned run record")

    return selected


def _policy_comparisons(conditions, run_records, repetitions) -> list[dict]:
    """Compare matched A/B repetitions while retaining unavailable partners."""
    paired = []

    for key in sorted({condition["pair_key"] for condition in conditions.values()}):
        members = [
            condition
            for condition in conditions.values()
            if condition["pair_key"] == key
            and condition["policy"] in {"equal_count", "token_balanced"}
        ]
        if {condition["policy"] for condition in members} != {
            "equal_count",
            "token_balanced",
        }:
            continue

        if len(members) != 2:
            raise ValueError("A policy comparison needs one condition per policy")

        metadata = {
            field: members[0][field]
            for field in ("manifest_sha256", "profile", "gpu_workers", "partitions")
        }
        if any(
            member[field] != value
            for member in members
            for field, value in metadata.items()
        ):
            raise ValueError("A policy comparison changed workload or execution controls")

        contrasts, incomplete = [], []
        for repetition in range(1, repetitions + 1):
            group = _policy_repetition(run_records, key, repetition)
            equal_count_run = group["equal_count"]
            token_balanced_run = group["token_balanced"]
            unavailable = [
                run["run_id"] for run in group.values() if run["state"] != "success"
            ]
            if unavailable:
                incomplete.append(
                    dict(
                        repetition=repetition,
                        equal_count_run=equal_count_run["run_id"],
                        token_balanced_run=token_balanced_run["run_id"],
                        equal_count_state=equal_count_run["state"],
                        token_balanced_state=token_balanced_run["state"],
                        unavailable_runs=sorted(unavailable),
                    )
                )
                continue

            contrasts.append(
                _policy_contrast(equal_count_run, token_balanced_run, repetition)
            )

        paired.append(
            dict(
                pair_key=key,
                condition_ids=sorted(condition["id"] for condition in members),
                **metadata,
                expected_repetitions=repetitions,
                completed_repetitions=len(contrasts),
                complete=len(contrasts) == repetitions,
                repetitions=contrasts,
                incomplete_repetitions=incomplete,
                seconds_saved=describe(
                    [contrast["seconds_saved"] for contrast in contrasts]
                ),
                percent_time_saved=describe(
                    [contrast["percent_time_saved"] for contrast in contrasts]
                ),
                log_time_ratio=describe(
                    [contrast["log_time_ratio"] for contrast in contrasts]
                ),
            )
        )

    return paired


def _compute_policy_comparisons(conditions, run_records, repetitions) -> list[dict]:
    """Compare policy C against each available matched baseline."""
    compute_pairs = []

    for key in sorted(
        {
            c["pair_key"]
            for c in conditions.values()
            if c["policy"] == "estimated_compute"
        }
    ):
        policies = {c["policy"] for c in conditions.values() if c["pair_key"] == key}
        for baseline_policy in ("equal_count", "token_balanced"):
            if baseline_policy not in policies:
                continue

            contrasts = []
            for repetition in range(1, repetitions + 1):
                matched = {
                    row["policy"]: row
                    for row in run_records
                    if row["pair_key"] == key
                    and row["repetition"] == repetition
                    and row["state"] == "success"
                }

                if baseline_policy not in matched or "estimated_compute" not in matched:
                    continue

                baseline_run, compute_run = (
                    matched[baseline_policy],
                    matched["estimated_compute"],
                )

                if baseline_run["plan_sha256"] != compute_run["plan_sha256"]:
                    raise ValueError(
                        "A compute-policy comparison changed the processing graph"
                    )

                contrasts.append(
                    dict(
                        repetition=repetition,
                        baseline_run=baseline_run["run_id"],
                        compute_run=compute_run["run_id"],
                        seconds_saved=baseline_run["complete_job_seconds"]
                        - compute_run["complete_job_seconds"],
                        speedup=baseline_run["complete_job_seconds"]
                        / compute_run["complete_job_seconds"],
                        baseline_generated_tokens=baseline_run["work"][
                            "generated_tokens"
                        ],
                        compute_generated_tokens=compute_run["work"][
                            "generated_tokens"
                        ],
                        output_hashes_equal=baseline_run["output_hashes"]
                        == compute_run["output_hashes"],
                        rouge_l_f1_difference=compute_run["rouge_l_f1"]
                        - baseline_run["rouge_l_f1"],
                    )
                )

            compute_pairs.append(
                dict(
                    pair_key=key,
                    baseline_policy=baseline_policy,
                    complete=len(contrasts) == repetitions,
                    repetitions=contrasts,
                    seconds_saved=describe([row["seconds_saved"] for row in contrasts]),
                )
            )

    return compute_pairs


def _strong_scaling(conditions, run_records, repetitions) -> list[dict]:
    """Use each policy's own one-GPU baseline and unchanged partition membership."""
    scaling = []

    for key in sorted({c["scaling_key"] for c in conditions.values()}):
        members = [c for c in conditions.values() if c["scaling_key"] == key]

        if not any(c["gpu_workers"] == 1 for c in members) or len(members) < 2:
            continue

        if len({c["assignments_sha256"] for c in members}) != 1:
            raise ValueError("Strong scaling changed partition membership")

        member_ids = {c["id"] for c in members}
        series = []
        for repetition in range(1, repetitions + 1):
            group = {
                r["gpu_workers"]: r
                for r in run_records
                if r["condition_id"] in member_ids
                and r["repetition"] == repetition
                and r["state"] == "success"
            }

            if 1 not in group:
                continue

            baseline_run = group[1]
            for gpu_workers, scaled_run in sorted(group.items()):
                if baseline_run["plan_sha256"] != scaled_run["plan_sha256"]:
                    raise ValueError("Strong scaling changed the processing graph")

                speedup = (
                    baseline_run["complete_job_seconds"]
                    / scaled_run["complete_job_seconds"]
                )
                series.append(
                    dict(
                        repetition=repetition,
                        gpu_workers=gpu_workers,
                        baseline_run=baseline_run["run_id"],
                        run_id=scaled_run["run_id"],
                        speedup=speedup,
                        efficiency=speedup / gpu_workers,
                        generated_tokens=scaled_run["work"]["generated_tokens"],
                        output_hashes_equal_to_baseline=scaled_run["output_hashes"]
                        == baseline_run["output_hashes"],
                    )
                )

        scaling.append(
            dict(
                scaling_key=key,
                condition_ids=sorted(member_ids),
                repetitions=series,
                by_gpu_count={
                    str(gpu_workers): dict(
                        speedup=describe(
                            [
                                r["speedup"]
                                for r in series
                                if r["gpu_workers"] == gpu_workers
                            ]
                        ),
                        efficiency=describe(
                            [
                                r["efficiency"]
                                for r in series
                                if r["gpu_workers"] == gpu_workers
                            ]
                        ),
                    )
                    for gpu_workers in sorted({c["gpu_workers"] for c in members})
                },
            )
        )

    return scaling


def summarize_campaign(directory):
    """Revalidate campaign evidence and build matched performance comparisons."""
    directory = Path(directory).resolve()
    plan = load_campaign(directory)
    conditions = {condition["id"]: condition for condition in plan["conditions"]}
    repetitions = plan["repetitions"]
    run_records, attempt_records = _load_run_records(directory, plan, conditions)

    condition_summaries = _condition_summaries(conditions, run_records, repetitions)
    policy_comparisons = _policy_comparisons(conditions, run_records, repetitions)
    compute_comparisons = _compute_policy_comparisons(
        conditions, run_records, repetitions
    )
    strong_scaling = _strong_scaling(conditions, run_records, repetitions)

    weak, size_sweeps = supporting_reports(plan, run_records)
    result = dict(
        weak_scaling=weak,
        workload_size=size_sweeps,
        format_version=1,
        campaign_id=plan["campaign_id"],
        purpose=plan["purpose"],
        complete=all(row["state"] == "success" for row in run_records),
        run_states=dict(Counter(row["state"] for row in run_records)),
        attempt_states=dict(Counter(row["state"] for row in attempt_records)),
        conditions=condition_summaries,
        runs=run_records,
        attempts=attempt_records,
        policy_comparisons=policy_comparisons,
        strong_scaling=strong_scaling,
        interpretation=[
            "Only the latest successful, nonexcluded attempt supplies each planned repetition; every attempt remains listed.",
            "Startup and preparation remain in complete-job time. Launcher time is retained separately in attempt status.",
            "Policy contrasts pair the same repetition, manifest, K, p and inference controls. Positive seconds_saved favors token balancing.",
            "Strong scaling uses each policy's own matched one-GPU repetition with identical manifest and assignments.",
            "Retries occurred outside the original randomized position; inspect their recorded timing and reasons before drawing conclusions.",
            "Generated work and quality may differ. Timing improvements alone do not establish equivalent outputs.",
            "Incomplete conditions and low repetition counts are explicit; no statistical-significance claim is inferred.",
        ],
    )

    if compute_comparisons:
        result["compute_policy_comparisons"] = compute_comparisons

    if "stage_order" in plan:
        result["stage_order"] = plan["stage_order"]
        result["stages"] = {
            stage: dict(
                Counter(
                    row["state"] for row in run_records if row.get("stage") == stage
                )
            )
            for stage in plan["stage_order"]
        }

    sensitivity = sensitivity_reports(
        plan, run_records, lambda path: read_json(directory / path)
    )

    if sensitivity["batching_interaction"]:
        result["batching_interactions"] = sensitivity["batching_interaction"]

    if sensitivity["partition_count"]:
        result["partition_count_sensitivity"] = sensitivity["partition_count"]

    chunk_sizes = chunk_size_reports(
        plan, run_records, lambda path: read_json(directory / path)
    )

    if chunk_sizes:
        result["chunk_size_batching"] = chunk_sizes

    input_volume = input_volume_reports(
        plan, run_records, lambda path: read_json(directory / path)
    )

    if input_volume:
        result["input_volume"] = input_volume

    for kind in (ADMISSION_WINDOW_KIND, STREAMING_KIND, MERGE_BATCHING_KIND):
        scheduling_reports = document_schedule_reports(
            kind, plan, run_records, lambda path: read_json(directory / path)
        )
        if scheduling_reports:
            result[f"{kind}_comparisons"] = scheduling_reports

    if any(group["kind"] == HISTORICAL_KIND for group in plan.get("comparisons", [])):
        result["historical_document_streaming"] = historical_streaming_performance(
            plan, run_records, directory
        )

    scalar_sizes = scalar_size_reports(
        plan, run_records, lambda path: read_json(directory / path)
    )
    if scalar_sizes:
        result["scalar_chunk_size"] = scalar_sizes

    quantization = quantization_reports(
        plan, run_records, lambda path: read_json(directory / path)
    )

    if quantization:
        result["quantization_batching"] = quantization

    execution_policies = execution_policy_reports(
        plan, run_records, lambda path: read_json(directory / path)
    )

    if execution_policies:
        result["execution_policy_comparisons"] = execution_policies

    if "run_programme" in plan:
        from spark_llm_summarization.experiments.run_programme import (
            experiment_summaries,
        )

        programme = read_json(directory / plan["run_programme"]["path"])
        result["experiments"] = experiment_summaries(programme, run_records)
        result["run_reuse"] = {
            key: programme[key]
            for key in (
                "source_conditions",
                "unique_conditions",
                "planned_runs",
                "reused_runs",
            )
        }
        result["interpretation"].append(
            "Experiments reference shared run IDs. Reuse adds neither timing repetitions nor independent workload samples."
        )

    return result


def report_campaign(directory):
    directory = Path(directory).resolve()
    report = summarize_campaign(directory)
    reports = directory / "reports"
    reports.mkdir(exist_ok=True)
    (reports / "summary.json").write_bytes(json_bytes(report))
    fields = [
        "run_id",
        "condition_id",
        "repetition",
        "order_index",
        "policy",
        "gpu_workers",
        "partitions",
        "profile",
        "state",
        "attempt_count",
        "complete_job_seconds",
        "documents_per_second",
        "source_tokens_per_second",
        "documents_per_allocated_gpu_hour",
        "llm_stage_seconds",
        "rouge_l_f1",
        "result",
        "error",
    ]

    if "stage_order" in report:
        fields.insert(2, "stage")

    if any("weight_format" in row for row in report["runs"]):
        fields.insert(2, "weight_format")

    with (reports / "runs.csv").open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(report["runs"])

    return report
