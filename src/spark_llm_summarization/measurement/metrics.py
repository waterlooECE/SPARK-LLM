"""Rebuild run metrics from saved traces; never add overlapping task durations to wall time."""

from collections import Counter, defaultdict
import json
import math
from pathlib import Path
import statistics

from spark_llm_summarization.measurement.traces import read_events, validate_call_traces
from spark_llm_summarization.partitioning.cost_model import validate_cost_hardware
from spark_llm_summarization.summarization.loading import validate_model_identity


def read_spark_events(directory):
    """Read Spark 4 event-log directories and historical single-file logs."""
    tasks, stages = {}, {}
    ended = False

    for path in sorted(Path(directory).rglob("*")):
        if (
            not path.is_file()
            or path.name.startswith(".")
            or path.name.startswith("appstatus")
        ):
            continue

        if not (path.name.startswith("events_") or path.name.startswith("app-")):
            continue
        for line in path.read_text().splitlines():
            row = json.loads(line)
            if row["Event"] == "SparkListenerTaskEnd":
                info = row["Task Info"]
                key = (row["Stage ID"], info["Task ID"])
                if key in tasks:
                    raise ValueError("Duplicate native Spark task record")
                tasks[key] = row
            elif row["Event"] == "SparkListenerStageSubmitted":
                info = row["Stage Info"]
                stages[info["Stage ID"]] = info
            elif row["Event"] == "SparkListenerApplicationEnd":
                ended = True

    if not tasks or not ended:
        raise ValueError("Spark event log is missing or not closed")

    return tasks, stages


def describe(values):
    return dict(
        n=len(values),
        median=statistics.median(values) if values else None,
        mean=statistics.mean(values) if values else None,
        minimum=min(values) if values else None,
        maximum=max(values) if values else None,
        sample_stdev=statistics.stdev(values) if len(values) > 1 else None,
    )


def duration_summary(seconds, *, p95_min_tasks=20):
    """Summarize task durations, using nearest-rank p95 only for at least 20 tasks."""
    values = sorted(seconds)
    if not values:
        raise ValueError("No task durations")

    median = statistics.median(values)
    result = dict(
        count=len(values),
        median_seconds=median,
        maximum_seconds=values[-1],
        max_to_median=values[-1] / median if median else None,
        p95_min_tasks=p95_min_tasks,
    )
    if len(values) >= p95_min_tasks:

        import math

        result["p95_seconds"] = values[math.ceil(0.95 * len(values)) - 1]

    return result


def interval_union_ns(intervals):
    end = None
    total = 0
    for left, right in sorted(intervals):
        if right < left:
            raise ValueError("Negative interval")
        total += max(0, right - max(left, end if end is not None else left))
        end = max(right, end if end is not None else right)
    return total


def compute_cost_metrics(placement, calls):
    """Compare fixed source estimates with scalar work, without treating it as job time."""
    observed = defaultdict(float)

    for call in calls.values():
        if call["statistics"]["batch_width"] != 1:
            raise ValueError("Compute-cost work attribution requires scalar calls")
        observed[call["document_id"]] += call["statistics"]["generation_seconds"]

    estimates = {
        row["document_id"]: row["estimated_seconds"]
        for row in placement["estimated_work"]
    }
    memberships = {
        row["document_id"]: row["partition_id"] for row in placement["assignments"]
    }
    if set(estimates) != set(observed) or set(estimates) != set(memberships):
        raise ValueError("Compute-cost estimates do not cover the observed documents")

    totals = [0.0] * placement["partition_count"]
    documents = []

    for identifier, prediction in estimates.items():
        totals[memberships[identifier]] += observed[identifier]
        documents.append(
            dict(
                document_id=identifier,
                partition_id=memberships[identifier],
                predicted_generation_seconds=prediction,
                observed_generation_seconds=observed[identifier],
                residual_seconds=observed[identifier] - prediction,
            )
        )

    return dict(
        model_sha256=placement["cost_model_sha256"],
        documents=documents,
        predicted_partition_seconds=placement["predicted_partition_seconds"],
        observed_partition_generation_seconds=totals,
        interpretation="Scalar generation work excludes initialization, queueing and Spark costs. Complete-job time and planning spans remain separate.",
    )


def build_metrics(output):
    output = Path(output)
    read = lambda name: json.loads((output / name).read_text())
    config, accepted, timing = (
        read("resolved-config.json"),
        read("accepted.json"),
        read("timing.json"),
    )
    elapsed = (timing["finish_monotonic_ns"] - timing["start_monotonic_ns"]) / 1e9
    if (
        not math.isfinite(elapsed)
        or elapsed <= 0
        or timing["complete_job_seconds"] != elapsed
    ):
        raise ValueError(
            "Complete-job duration differs from the saved monotonic interval"
        )

    events = read_events(
        {**read("raw/session.json"), "directory": str((output / "raw").resolve())}
    )
    calls = validate_call_traces(
        events,
        read("plans.json"),
        source_token_counts={
            r["document_id"]: r["source_token_count"]
            for r in read("assignments.json")["assignments"]
        },
        chunk_source_tokens=config["chunking"]["max_source_tokens"],
        distributed=config["execution"].get("scheduling_mode") == "independent_chunks",
    )
    partitions, pool = read("partition-results.json"), read("worker-pool.json")

    for replica in pool["replicas"]:
        validate_model_identity(replica["model_identity"], config)

    native, stages = read_spark_events(output / "raw/spark-events")
    joined = []
    bounds = defaultdict(list)

    for partition in partitions:
        task = partition["task"]
        row = native[(task["stage_id"], task["task_attempt_id"])]
        info = row["Task Info"]
        if info["Attempt"] != 0 or row["Task End Reason"]["Reason"] != "Success":
            raise ValueError("Failed/retried accepted document task")
        launch, finish = info["Launch Time"], info["Finish Time"]
        joined.append(
            dict(
                partition_id=partition["partition_id"],
                task=task,
                launch_time_ms=launch,
                finish_time_ms=finish,
                duration_seconds=(finish - launch) / 1000,
                document_count=len(partition["document_ids"]),
                llm_work=bool(partition.get("measurements", partition["document_ids"])),
                native_metrics=row["Task Metrics"],
                phase=partition.get("phase", "document"),
            )
        )
        bounds[task["host"]].append(
            (
                launch * 10**6 - 10**6 - partition["started_monotonic_ns"],
                finish * 10**6 + 10**6 - partition["finished_monotonic_ns"],
            )
        )

    alignment = {}

    for host, values in bounds.items():
        lower, upper = max(v[0] for v in values), min(v[1] for v in values)
        alignment[host] = dict(
            offset_lower_ns=lower,
            offset_upper_ns=upper,
            consistent=lower <= upper,
            uncertainty_seconds=max(0, upper - lower) / 1e9,
        )

    timeline = []

    for call in calls.values():
        bound = alignment[call["host"]]
        stamps = {}
        for key in (
            "dependency_ready_ns",
            "queue_entry_ns",
            "dispatch_ns",
            "gpu_start_ns",
            "gpu_end_ns",
            "output_available_ns",
        ):
            stamps[key] = dict(
                local_monotonic_ns=call[key],
                driver_seconds_interval=(
                    [
                        (call[key] + bound[offset] - timing["start_wall_time_ns"]) / 1e9
                        for offset in ("offset_lower_ns", "offset_upper_ns")
                    ]
                    if bound["consistent"]
                    else None
                ),
            )
        timeline.append(
            dict(call_id=call["call_id"], host=call["host"], timestamps=stamps)
        )

    nonempty = [row for row in joined if row["document_count"]]
    if not nonempty:
        raise ValueError("No document work")

    first = min(row["launch_time_ms"] for row in joined if row["llm_work"])
    last = max(row["finish_time_ms"] for row in joined if row["llm_work"])
    worker = {}

    for host in sorted({row["task"]["host"] for row in joined}):
        local = [row for row in calls.values() if row["host"] == host]
        tasks = [row for row in joined if row["task"]["host"] == host]
        results = [row for row in partitions if row["task"]["host"] == host]
        gpu = interval_union_ns((r["gpu_start_ns"], r["gpu_end_ns"]) for r in local)
        window = max(r["finished_monotonic_ns"] for r in results) - min(
            r["started_monotonic_ns"] for r in results
        )
        samples = [
            e for e in events if e["host"] == host and e["event"] == "gpu_sample"
        ]
        worker[host] = dict(
            document_gpu_generation_seconds=gpu / 1e9,
            observed_python_task_window_seconds=window / 1e9,
            no_document_generation_in_task_window_seconds=(window - gpu) / 1e9,
            task_occupancy_seconds=interval_union_ns(
                (r["launch_time_ms"] * 10**6, r["finish_time_ms"] * 10**6)
                for r in tasks
            )
            / 1e9,
            end_of_job_drain_seconds=max(
                0, (last - max(r["finish_time_ms"] for r in tasks)) / 1000
            ),
            gpu_sample_count=len(samples),
            gpu_sample_error_count=sum(
                e["host"] == host and e["event"] == "gpu_sample_error" for e in events
            ),
            sampled_device_utilization_mean_percent=(
                statistics.mean(e["utilization_percent"] for e in samples)
                if samples
                else None
            ),
            sampled_device_memory_peak_bytes=max(
                (e["memory_used_bytes"] for e in samples), default=None
            ),
            pytorch_peak_allocated_bytes=max(
                (r["statistics"]["peak_allocated_bytes"] for r in local), default=None
            ),
            pytorch_peak_reserved_bytes=max(
                (r["statistics"]["peak_reserved_bytes"] for r in local), default=None
            ),
        )
        if not samples:
            raise ValueError(f"No GPU samples for {host}")

    tail_task = max(nonempty, key=lambda row: row["finish_time_ms"])
    completions = [
        e
        for e in events
        if e["event"] == "document_completed" and e["task"] == tail_task["task"]
    ]
    terminal = max(completions, key=lambda e: e["monotonic_ns"])
    receipts = {
        e["predecessor_call_id"]: e
        for e in events
        if e["event"] == "predecessor_received"
    }

    def consumer_available(key):
        return (
            receipts[key]["monotonic_ns"]
            if key in receipts
            else calls[key]["output_available_ns"]
        )

    chain, identifier = [], terminal["final_call_id"]
    while identifier:
        row = calls[identifier]
        prior = [
            c
            for c in calls.values()
            if c["host"] == row["host"]
            and c["gpu_end_ns"] <= row["gpu_start_ns"]
            and c["call_id"] != identifier
        ]
        previous = max(prior, key=lambda c: c["gpu_end_ns"], default=None)
        busy = interval_union_ns(
            (
                max(c["gpu_start_ns"], row["dependency_ready_ns"]),
                min(c["gpu_end_ns"], row["dispatch_ns"]),
            )
            for c in prior
            if c["gpu_end_ns"] > row["dependency_ready_ns"]
            and c["gpu_start_ns"] < row["dispatch_ns"]
        )
        chain.append(
            dict(
                call_id=identifier,
                predecessor_ids=row["predecessor_ids"],
                dependency_ready_ns=row["dependency_ready_ns"],
                admission_delay_seconds=(
                    row["queue_entry_ns"] - row["dependency_ready_ns"]
                )
                / 1e9,
                queue_wait_seconds=(row["dispatch_ns"] - row["queue_entry_ns"]) / 1e9,
                preparation_seconds=(row["gpu_start_ns"] - row["dispatch_ns"]) / 1e9,
                gpu_execution_seconds=(row["gpu_end_ns"] - row["gpu_start_ns"]) / 1e9,
                output_processing_seconds=(
                    row["output_available_ns"] - row["gpu_end_ns"]
                )
                / 1e9,
                prior_gpu_call_id=previous["call_id"] if previous else None,
                observed_gpu_busy_during_ready_to_dispatch_seconds=busy / 1e9,
            )
        )
        identifier = max(row["predecessor_ids"], key=consumer_available, default=None)
    batches = {c["batch_id"]: c for c in calls.values()}
    seen_batches = set()
    counters = Counter()
    by_stage = defaultdict(Counter)

    for row in calls.values():
        stats = row["statistics"]
        for key in (
            "input_tokens",
            "payload_input_tokens",
            "prompt_tokens",
            "generated_tokens",
            "payload_tokens",
            "padding_tokens",
            "eos_inactive_slots",
        ):
            counters[key] += stats[key]
            by_stage[stats["stage"]][key] += stats[key]
        if row["batch_id"] not in seen_batches:
            seen_batches.add(row["batch_id"])
            by_stage[stats["stage"]]["generate_timer_seconds"] += stats[
                "generation_seconds"
            ]
        counters["eos_calls"] += stats["eos_reached"]
        counters["cap_hit_calls"] += stats["hit_token_cap"]
        counters[f"{stats['stage']}_calls"] += 1

    for stage in by_stage:
        by_stage[stage]["gpu_execution_seconds"] = sum(
            interval_union_ns(
                (c["gpu_start_ns"], c["gpu_end_ns"])
                for c in calls.values()
                if c["host"] == host and c["statistics"]["stage"] == stage
            )
            / 1e9
            for host in worker
        )

    t, n, p = (
        timing["complete_job_seconds"],
        accepted["document_count"],
        config["execution"]["gpu_workers"],
    )
    stage_delays = {}

    for stage, info in stages.items():
        launches = [
            row["Task Info"]["Launch Time"]
            for (s, _), row in native.items()
            if s == stage
        ]
        if launches:
            stage_delays[str(stage)] = (min(launches) - info["Submission Time"]) / 1000

    result = dict(
        format_version=1,
        complete_job_seconds=t,
        documents_per_second=n / t,
        source_tokens_per_second=accepted["source_tokens"] / t,
        documents_per_allocated_gpu_hour=3600 * n / (p * t),
        source_tokens=accepted["source_tokens"],
        document_count=n,
        allocated_gpus=p,
        llm_stage_seconds=(last - first) / 1000,
        llm_stage_driver_launch_ms=first,
        llm_stage_driver_finish_ms=last,
        document_partition_tasks=duration_summary(
            [r["duration_seconds"] for r in joined]
        ),
        empty_document_partitions=sum(not row["document_count"] for row in joined),
        scheduling_mode=config["execution"].get("scheduling_mode", "document_owned"),
        task_statistics_by_phase={
            phase: duration_summary(
                [r["duration_seconds"] for r in joined if r["phase"] == phase]
            )
            for phase in sorted({r["phase"] for r in joined})
        },
        dependency_receipts=[e for e in events if e["event"] == "predecessor_received"],
        work=dict(counters),
        work_by_stage={key: dict(value) for key, value in by_stage.items()},
        realized_batch_widths=dict(
            Counter(str(c["statistics"]["batch_width"]) for c in batches.values())
        ),
        workers=worker,
        document_tasks=joined,
        host_clock_alignment=alignment,
        call_timeline=timeline,
        driver_wall_vs_monotonic_drift_seconds=(
            timing["finish_wall_time_ns"] - timing["start_wall_time_ns"]
        )
        / 1e9
        - t,
        driver_phases=timing["phases"],
        stage_submission_to_first_launch_seconds=stage_delays,
        model_initialization=[row["model_identity"] for row in pool["replicas"]],
        startup_warmup_calls=sum(
            len(row["warmup_measurements"]) for row in pool["replicas"]
        ),
        spark_failed_tasks=sum(
            row["Task End Reason"]["Reason"] != "Success" for row in native.values()
        ),
        spark_retried_tasks=sum(
            row["Task Info"]["Attempt"] > 0 for row in native.values()
        ),
        observed_completion_chain=dict(
            terminal_document_id=terminal["document_id"],
            terminal_task=tail_task["task"],
            latest_predecessor_chain=list(reversed(chain)),
        ),
        interpretation=[
            "Complete job includes corpus preparation, initialization/warmup, written summaries and trace completeness; excludes Spark shutdown and quality scoring.",
            "Task counters and nested driver phases overlap; do not sum them into a wall-time breakdown.",
            "Stage submission-to-launch includes resource waits, not just scheduler CPU cost.",
            "Device utilization samples cover initialization through completion and are not per-process utilization.",
            "No-generation windows include CPU work and waiting; they are not proof of physical GPU idleness.",
            "Clock offsets are bounded by driver task launch/finish, with 1 ms timestamp rounding allowance; cross-host event order is uncertain within these bounds.",
            "Independent chunk mode includes a global chunk barrier and regroup shuffle; consumer receipt timestamps are local availability, not remote production times.",
            "The terminal task is driver-observed. Its latest-predecessor chain and resource links describe observed delays, not counterfactual scheduling causality.",
        ],
    )
    if config["execution"].get("partition_policy") == "estimated_compute":
        validate_cost_hardware(config["compute_cost"]["model"], pool)
        result["compute_cost"] = compute_cost_metrics(read("assignments.json"), calls)

    return result


def analyze_run(output):
    metrics = build_metrics(output)
    target = Path(output) / "metrics.json"
    target.write_text(json.dumps(metrics, indent=2, allow_nan=False) + "\n")
    return metrics


def analyze_failure(output):
    """Retain spent work from an incomplete run without reporting useful throughput."""
    output = Path(output)
    failure = json.loads((output / "failure.json").read_text())
    session = json.loads((output / "raw/session.json").read_text())
    events = read_events({**session, "directory": str((output / "raw").resolve())})
    completed = [e for e in events if e["event"] == "call_completed"]
    failed = [e for e in events if e["event"] == "call_failed"]
    tasks, _ = read_spark_events(output / "raw/spark-events")
    result = dict(
        success=False,
        accepted_documents=0,
        error=failure["error"],
        elapsed_seconds_to_failure=failure.get("elapsed_seconds_to_failure"),
        completed_calls_before_failure=len(completed),
        failed_calls=failed,
        known_generated_tokens=sum(
            e["statistics"]["generated_tokens"] for e in completed
        ),
        known_completed_generation_seconds=sum(
            e["statistics"]["generation_seconds"]
            for e in {r["batch_id"]: r for r in completed}.values()
        ),
        failed_or_retried_native_tasks=[
            e
            for e in tasks.values()
            if e["Task End Reason"]["Reason"] != "Success"
            or e["Task Info"]["Attempt"] > 0
        ],
        native_task_seconds_spent=sum(
            (e["Task Info"]["Finish Time"] - e["Task Info"]["Launch Time"]) / 1000
            for e in tasks.values()
        ),
        unknown_generated_tokens_for_interrupted_calls=True,
        interpretation="Spent task seconds overlap. Partial output does not count as an accepted document; interrupted GPU/output counts are unknown.",
    )
    (output / "failure-metrics.json").write_text(
        json.dumps(result, indent=2, allow_nan=False) + "\n"
    )

    return result
