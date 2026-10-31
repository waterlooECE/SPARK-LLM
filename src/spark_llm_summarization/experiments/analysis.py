"""Aggregate accepted repetitions and matched policy/scaling contrasts from a campaign."""

from collections import Counter
import csv
from pathlib import Path

from spark_llm_summarization.artifacts import fingerprint, json_bytes, read_json
from spark_llm_summarization.experiments.runner import (
    attempt_state,
    attempts_for,
    load_campaign,
    validate_attempt,
)
from spark_llm_summarization.experiments.comparisons import supporting_reports
from spark_llm_summarization.measurement.metrics import describe
from spark_llm_summarization.experiments.sensitivity import sensitivity_reports
from spark_llm_summarization.experiments.chunk_sizes import (
    KIND as CHUNK_SIZE_KIND,
    chunk_size_reports,
)
from spark_llm_summarization.experiments.quantization import (
    KIND as QUANTIZATION_KIND,
    quantization_reports,
)
from spark_llm_summarization.config import weight_format


def summarize_campaign(directory):
    directory = Path(directory).resolve()
    plan = load_campaign(directory)
    conditions = {c["id"]: c for c in plan["conditions"]}
    inference_conditions = {
        identifier
        for group in plan.get("comparisons", [])
        if group["kind"] in {CHUNK_SIZE_KIND, QUANTIZATION_KIND}
        for identifier in group["conditions"]
    }
    batching_conditions = {
        identifier
        for group in plan.get("comparisons", [])
        if group["kind"] in {"batching_interaction", CHUNK_SIZE_KIND, QUANTIZATION_KIND}
        for identifier in group["conditions"]
    }
    rows, attempts = [], []

    for run in plan["order"]:
        condition = conditions[run["condition_id"]]
        paths = attempts_for(directory, run["run_id"])
        for attempt in paths:
            state = attempt_state(attempt)
            record = dict(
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
                    record[key] = read_json(attempt / filename)
            attempts.append(record)
        row = dict(
            **run,
            policy=condition["policy"],
            gpu_workers=condition["gpu_workers"],
            partitions=condition["partitions"],
            profile=condition["profile"],
            attempt_count=len(paths),
            state=attempt_state(paths[-1]) if paths else "pending",
        )
        config = read_json(directory / condition["config"])
        if "weight_format" in config["model"]:
            row["weight_format"] = weight_format(config)
        if row["state"] == "success":
            try:
                attempt = paths[-1]
                metrics = validate_attempt(directory, plan, condition, attempt)
                quality, accepted = read_json(
                    attempt / "result/quality.json"
                ), read_json(attempt / "result/accepted.json")
                row.update(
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
                    task_max_to_median=metrics["document_partition_tasks"][
                        "max_to_median"
                    ],
                )
                if condition["id"] in batching_conditions:
                    row["realized_batch_widths"] = metrics["realized_batch_widths"]
                if condition["id"] in inference_conditions:
                    row["work_by_stage"] = metrics["work_by_stage"]
                    row["worker_memory_peaks"] = {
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
            except (ValueError, KeyError, OSError, TypeError, ArithmeticError) as exc:
                row.update(state="invalid", error=str(exc))
        rows.append(row)

    by_condition = {}

    for identifier, condition in conditions.items():
        selected = [r for r in rows if r["condition_id"] == identifier]
        successful = [r for r in selected if r["state"] == "success"]
        by_condition[identifier] = dict(
            condition=condition,
            expected_repetitions=plan["repetitions"],
            completed_repetitions=len(successful),
            complete=len(successful) == plan["repetitions"],
            states=dict(Counter(r["state"] for r in selected)),
            statistics={
                key: describe([r[key] for r in successful])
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

    paired = []

    for key in sorted({c["pair_key"] for c in conditions.values()}):
        members = [
            c
            for c in conditions.values()
            if c["pair_key"] == key and c["policy"] in {"equal_count", "token_balanced"}
        ]
        if {c["policy"] for c in members} != {"equal_count", "token_balanced"}:
            continue
        contrasts = []
        for repetition in range(1, plan["repetitions"] + 1):
            group = {
                r["policy"]: r
                for r in rows
                if r["pair_key"] == key
                and r["repetition"] == repetition
                and r["state"] == "success"
                and r["policy"] in {"equal_count", "token_balanced"}
            }
            if len(group) != 2:
                continue
            a, b = group["equal_count"], group["token_balanced"]
            if a["plan_sha256"] != b["plan_sha256"]:
                raise ValueError("A policy pair changed the frozen processing graph")
            contrasts.append(
                dict(
                    repetition=repetition,
                    equal_count_run=a["run_id"],
                    token_balanced_run=b["run_id"],
                    seconds_saved=a["complete_job_seconds"] - b["complete_job_seconds"],
                    percent_time_saved=100
                    * (1 - b["complete_job_seconds"] / a["complete_job_seconds"]),
                    balanced_over_equal_count_speedup=a["complete_job_seconds"]
                    / b["complete_job_seconds"],
                    equal_count_generated_tokens=a["work"]["generated_tokens"],
                    token_balanced_generated_tokens=b["work"]["generated_tokens"],
                    output_hashes_equal=a["output_hashes"] == b["output_hashes"],
                    rouge_l_f1_difference=b["rouge_l_f1"] - a["rouge_l_f1"],
                )
            )
        paired.append(
            dict(
                pair_key=key,
                condition_ids=sorted(c["id"] for c in members),
                complete=len(contrasts) == plan["repetitions"],
                repetitions=contrasts,
                seconds_saved=describe([c["seconds_saved"] for c in contrasts]),
                percent_time_saved=describe(
                    [c["percent_time_saved"] for c in contrasts]
                ),
            )
        )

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
            for repetition in range(1, plan["repetitions"] + 1):
                matched = {
                    row["policy"]: row
                    for row in rows
                    if row["pair_key"] == key
                    and row["repetition"] == repetition
                    and row["state"] == "success"
                }
                if baseline_policy not in matched or "estimated_compute" not in matched:
                    continue
                baseline, candidate = (
                    matched[baseline_policy],
                    matched["estimated_compute"],
                )
                if baseline["plan_sha256"] != candidate["plan_sha256"]:
                    raise ValueError(
                        "A compute-policy comparison changed the processing graph"
                    )
                contrasts.append(
                    dict(
                        repetition=repetition,
                        baseline_run=baseline["run_id"],
                        compute_run=candidate["run_id"],
                        seconds_saved=baseline["complete_job_seconds"]
                        - candidate["complete_job_seconds"],
                        speedup=baseline["complete_job_seconds"]
                        / candidate["complete_job_seconds"],
                        baseline_generated_tokens=baseline["work"]["generated_tokens"],
                        compute_generated_tokens=candidate["work"]["generated_tokens"],
                        output_hashes_equal=baseline["output_hashes"]
                        == candidate["output_hashes"],
                        rouge_l_f1_difference=candidate["rouge_l_f1"]
                        - baseline["rouge_l_f1"],
                    )
                )
            compute_pairs.append(
                dict(
                    pair_key=key,
                    baseline_policy=baseline_policy,
                    complete=len(contrasts) == plan["repetitions"],
                    repetitions=contrasts,
                    seconds_saved=describe([row["seconds_saved"] for row in contrasts]),
                )
            )

    scaling = []

    for key in sorted({c["scaling_key"] for c in conditions.values()}):
        members = [c for c in conditions.values() if c["scaling_key"] == key]
        if not any(c["gpu_workers"] == 1 for c in members) or len(members) < 2:
            continue
        if len({c["assignments_sha256"] for c in members}) != 1:
            raise ValueError("Strong scaling changed partition membership")
        member_ids = {c["id"] for c in members}
        series = []
        for repetition in range(1, plan["repetitions"] + 1):
            group = {
                r["gpu_workers"]: r
                for r in rows
                if r["condition_id"] in member_ids
                and r["repetition"] == repetition
                and r["state"] == "success"
            }
            if 1 not in group:
                continue
            baseline = group[1]
            for p, row in sorted(group.items()):
                if baseline["plan_sha256"] != row["plan_sha256"]:
                    raise ValueError("Strong scaling changed the processing graph")
                speedup = baseline["complete_job_seconds"] / row["complete_job_seconds"]
                series.append(
                    dict(
                        repetition=repetition,
                        gpu_workers=p,
                        baseline_run=baseline["run_id"],
                        run_id=row["run_id"],
                        speedup=speedup,
                        efficiency=speedup / p,
                        generated_tokens=row["work"]["generated_tokens"],
                        output_hashes_equal_to_baseline=row["output_hashes"]
                        == baseline["output_hashes"],
                    )
                )
        scaling.append(
            dict(
                scaling_key=key,
                condition_ids=sorted(member_ids),
                repetitions=series,
                by_gpu_count={
                    str(p): dict(
                        speedup=describe(
                            [r["speedup"] for r in series if r["gpu_workers"] == p]
                        ),
                        efficiency=describe(
                            [r["efficiency"] for r in series if r["gpu_workers"] == p]
                        ),
                    )
                    for p in sorted({c["gpu_workers"] for c in members})
                },
            )
        )

    weak, size_sweeps = supporting_reports(plan, rows)
    result = dict(
        weak_scaling=weak,
        workload_size=size_sweeps,
        format_version=1,
        campaign_id=plan["campaign_id"],
        purpose=plan["purpose"],
        complete=all(row["state"] == "success" for row in rows),
        run_states=dict(Counter(row["state"] for row in rows)),
        attempt_states=dict(Counter(row["state"] for row in attempts)),
        conditions=by_condition,
        runs=rows,
        attempts=attempts,
        policy_comparisons=paired,
        strong_scaling=scaling,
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
    if compute_pairs:
        result["compute_policy_comparisons"] = compute_pairs
    if "stage_order" in plan:
        result["stage_order"] = plan["stage_order"]
        result["stages"] = {
            stage: dict(
                Counter(row["state"] for row in rows if row.get("stage") == stage)
            )
            for stage in plan["stage_order"]
        }
    sensitivity = sensitivity_reports(
        plan, rows, lambda path: read_json(directory / path)
    )
    if sensitivity["batching_interaction"]:
        result["batching_interactions"] = sensitivity["batching_interaction"]
    if sensitivity["partition_count"]:
        result["partition_count_sensitivity"] = sensitivity["partition_count"]
    chunk_sizes = chunk_size_reports(
        plan, rows, lambda path: read_json(directory / path)
    )
    if chunk_sizes:
        result["chunk_size_batching"] = chunk_sizes
    quantization = quantization_reports(
        plan, rows, lambda path: read_json(directory / path)
    )
    if quantization:
        result["quantization_batching"] = quantization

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
