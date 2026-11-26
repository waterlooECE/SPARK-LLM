"""Rebuild run metrics from saved traces; never add overlapping task durations to wall time."""

from collections import Counter, defaultdict
import json
import math
from pathlib import Path
import statistics

from spark_llm_summarization.measurement.merge_batch_traces import validate_run_call_traces
from spark_llm_summarization.measurement.traces import read_events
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


def _join_native_tasks(partitions, native_tasks) -> tuple[list[dict], dict]:
    """Join physical results to native tasks and bound each host clock offset."""
    task_records = []
    host_bounds = defaultdict(list)

    for partition in partitions:
        task = partition["task"]
        native_task = native_tasks[(task["stage_id"], task["task_attempt_id"])]
        task_info = native_task["Task Info"]

        if (
            task_info["Attempt"] != 0
            or native_task["Task End Reason"]["Reason"] != "Success"
        ):
            raise ValueError("Failed/retried accepted document task")

        launch, finish = task_info["Launch Time"], task_info["Finish Time"]
        task_records.append(
            dict(
                partition_id=partition["partition_id"],
                task=task,
                launch_time_ms=launch,
                finish_time_ms=finish,
                duration_seconds=(finish - launch) / 1000,
                document_count=len(partition["document_ids"]),
                llm_work=bool(partition.get("measurements", partition["document_ids"])),
                native_metrics=native_task["Task Metrics"],
                phase=partition.get("phase", "document"),
            )
        )
        host_bounds[task["host"]].append(
            (
                launch * 10**6 - 10**6 - partition["started_monotonic_ns"],
                finish * 10**6 + 10**6 - partition["finished_monotonic_ns"],
            )
        )

    alignment = {}

    for host, values in host_bounds.items():
        lower, upper = max(v[0] for v in values), min(v[1] for v in values)
        alignment[host] = dict(
            offset_lower_ns=lower,
            offset_upper_ns=upper,
            consistent=lower <= upper,
            uncertainty_seconds=max(0, upper - lower) / 1e9,
        )

    return task_records, alignment


def _call_timeline(calls, alignment, timing) -> list[dict]:
    """Map host-local call timestamps to conservative driver-time intervals."""
    timeline = []

    for call in calls.values():
        host_alignment = alignment[call["host"]]
        timestamps = {}
        for key in (
            "dependency_ready_ns",
            "queue_entry_ns",
            "dispatch_ns",
            "gpu_start_ns",
            "gpu_end_ns",
            "output_available_ns",
        ):
            timestamps[key] = dict(
                local_monotonic_ns=call[key],
                driver_seconds_interval=(
                    [
                        (
                            call[key]
                            + host_alignment[offset]
                            - timing["start_wall_time_ns"]
                        )
                        / 1e9
                        for offset in ("offset_lower_ns", "offset_upper_ns")
                    ]
                    if host_alignment["consistent"]
                    else None
                ),
            )

        timeline.append(
            dict(call_id=call["call_id"], host=call["host"], timestamps=timestamps)
        )

    return timeline


def _worker_metrics(calls, task_records, partitions, events, last_finish_ms) -> dict:
    """Summarize per-host generation intervals, task occupancy and GPU samples."""
    workers = {}

    for host in sorted({task["task"]["host"] for task in task_records}):
        host_calls = [call for call in calls.values() if call["host"] == host]
        host_tasks = [task for task in task_records if task["task"]["host"] == host]
        host_partitions = [
            result for result in partitions if result["task"]["host"] == host
        ]
        generation_ns = interval_union_ns(
            (call["gpu_start_ns"], call["gpu_end_ns"]) for call in host_calls
        )
        task_window_ns = max(
            result["finished_monotonic_ns"] for result in host_partitions
        ) - min(result["started_monotonic_ns"] for result in host_partitions)
        samples = [
            event
            for event in events
            if event["host"] == host and event["event"] == "gpu_sample"
        ]
        workers[host] = dict(
            document_gpu_generation_seconds=generation_ns / 1e9,
            observed_python_task_window_seconds=task_window_ns / 1e9,
            no_document_generation_in_task_window_seconds=(
                task_window_ns - generation_ns
            )
            / 1e9,
            task_occupancy_seconds=interval_union_ns(
                (task["launch_time_ms"] * 10**6, task["finish_time_ms"] * 10**6)
                for task in host_tasks
            )
            / 1e9,
            end_of_job_drain_seconds=max(
                0,
                (last_finish_ms - max(task["finish_time_ms"] for task in host_tasks))
                / 1000,
            ),
            gpu_sample_count=len(samples),
            gpu_sample_error_count=sum(
                event["host"] == host and event["event"] == "gpu_sample_error"
                for event in events
            ),
            sampled_device_utilization_mean_percent=(
                statistics.mean(sample["utilization_percent"] for sample in samples)
                if samples
                else None
            ),
            sampled_device_memory_peak_bytes=max(
                (sample["memory_used_bytes"] for sample in samples), default=None
            ),
            pytorch_peak_allocated_bytes=max(
                (call["statistics"]["peak_allocated_bytes"] for call in host_calls),
                default=None,
            ),
            pytorch_peak_reserved_bytes=max(
                (call["statistics"]["peak_reserved_bytes"] for call in host_calls),
                default=None,
            ),
        )

        if not samples:
            raise ValueError(f"No GPU samples for {host}")

    return workers


def _completion_chain(events, calls, document_tasks) -> dict:
    """Follow the observed terminal document through its latest available predecessors."""
    terminal_task = max(document_tasks, key=lambda call: call["finish_time_ms"])
    completions = [
        event
        for event in events
        if event["event"] == "document_completed"
        and event["task"] == terminal_task["task"]
    ]
    completion_event = max(completions, key=lambda event: event["monotonic_ns"])
    receipts = {
        event["predecessor_call_id"]: event
        for event in events
        if event["event"] == "predecessor_received"
    }

    def consumer_available(key):
        return (
            receipts[key]["monotonic_ns"]
            if key in receipts
            else calls[key]["output_available_ns"]
        )

    chain, identifier = [], completion_event["final_call_id"]
    while identifier:
        call = calls[identifier]
        prior = [
            other_call
            for other_call in calls.values()
            if other_call["host"] == call["host"]
            and other_call["gpu_end_ns"] <= call["gpu_start_ns"]
            and other_call["call_id"] != identifier
        ]
        previous = max(
            prior, key=lambda other_call: other_call["gpu_end_ns"], default=None
        )
        busy = interval_union_ns(
            (
                max(other_call["gpu_start_ns"], call["dependency_ready_ns"]),
                min(other_call["gpu_end_ns"], call["dispatch_ns"]),
            )
            for other_call in prior
            if other_call["gpu_end_ns"] > call["dependency_ready_ns"]
            and other_call["gpu_start_ns"] < call["dispatch_ns"]
        )
        chain.append(
            dict(
                call_id=identifier,
                predecessor_ids=call["predecessor_ids"],
                dependency_ready_ns=call["dependency_ready_ns"],
                admission_delay_seconds=(
                    call["queue_entry_ns"] - call["dependency_ready_ns"]
                )
                / 1e9,
                queue_wait_seconds=(call["dispatch_ns"] - call["queue_entry_ns"]) / 1e9,
                preparation_seconds=(call["gpu_start_ns"] - call["dispatch_ns"]) / 1e9,
                gpu_execution_seconds=(call["gpu_end_ns"] - call["gpu_start_ns"]) / 1e9,
                output_processing_seconds=(
                    call["output_available_ns"] - call["gpu_end_ns"]
                )
                / 1e9,
                prior_gpu_call_id=previous["call_id"] if previous else None,
                observed_gpu_busy_during_ready_to_dispatch_seconds=busy / 1e9,
            )
        )
        identifier = max(call["predecessor_ids"], key=consumer_available, default=None)

    return dict(
        terminal_document_id=completion_event["document_id"],
        terminal_task=terminal_task["task"],
        latest_predecessor_chain=list(reversed(chain)),
    )


def _generation_work(calls, hosts) -> tuple[Counter, dict, dict]:
    """Count logical work and physical batches without double-counting shared calls."""
    batches = {call["batch_id"]: call for call in calls.values()}
    seen_batches = set()
    counters = Counter()
    by_stage = defaultdict(Counter)

    for call in calls.values():
        call_statistics = call["statistics"]
        for key in (
            "input_tokens",
            "payload_input_tokens",
            "prompt_tokens",
            "generated_tokens",
            "payload_tokens",
            "padding_tokens",
            "eos_inactive_slots",
        ):
            counters[key] += call_statistics[key]
            by_stage[call_statistics["stage"]][key] += call_statistics[key]

        if call["batch_id"] not in seen_batches:
            seen_batches.add(call["batch_id"])
            by_stage[call_statistics["stage"]]["generate_timer_seconds"] += (
                call_statistics["generation_seconds"]
            )

        counters["eos_calls"] += call_statistics["eos_reached"]
        counters["cap_hit_calls"] += call_statistics["hit_token_cap"]
        counters[f"{call_statistics['stage']}_calls"] += 1

    for stage in by_stage:
        by_stage[stage]["gpu_execution_seconds"] = sum(
            interval_union_ns(
                (call["gpu_start_ns"], call["gpu_end_ns"])
                for call in calls.values()
                if call["host"] == host and call["statistics"]["stage"] == stage
            )
            / 1e9
            for host in hosts
        )

    return counters, by_stage, batches


def _stage_launch_delays(native_tasks, native_stages) -> dict[str, float]:
    """Retain submission-to-launch delays, including resource waiting."""
    stage_delays = {}

    for stage_id, stage_info in native_stages.items():
        launches = [
            native_task["Task Info"]["Launch Time"]
            for (task_stage_id, _), native_task in native_tasks.items()
            if task_stage_id == stage_id
        ]

        if launches:
            stage_delays[str(stage_id)] = (
                min(launches) - stage_info["Submission Time"]
            ) / 1000

    return stage_delays


def build_metrics(output):
    """Rebuild accepted-run metrics from raw traces and native Spark events.

    Validate the saved timing and call evidence before deriving throughput,
    worker activity, batching statistics and the observed completion chain.
    """
    output = Path(output)

    def read(name):
        return json.loads((output / name).read_text())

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
    merge_width = config.get("batching", {}).get("merge_width", 1)
    calls = validate_run_call_traces(
        events,
        read("plans.json"),
        source_token_counts={
            assignment["document_id"]: assignment["source_token_count"]
            for assignment in read("assignments.json")["assignments"]
        },
        chunk_source_tokens=config["chunking"]["max_source_tokens"],
        merge_width=merge_width,
        distributed=config["execution"].get("scheduling_mode") == "independent_chunks",
    )

    partitions, pool = read("partition-results.json"), read("worker-pool.json")

    for replica in pool["replicas"]:
        validate_model_identity(replica["model_identity"], config)

    native_tasks, native_stages = read_spark_events(output / "raw/spark-events")
    task_records, alignment = _join_native_tasks(partitions, native_tasks)
    timeline = _call_timeline(calls, alignment, timing)
    document_tasks = [task for task in task_records if task["document_count"]]

    if not document_tasks:
        raise ValueError("No document work")

    first_launch_ms = min(
        task["launch_time_ms"] for task in task_records if task["llm_work"]
    )
    last_finish_ms = max(
        task["finish_time_ms"] for task in task_records if task["llm_work"]
    )
    workers = _worker_metrics(calls, task_records, partitions, events, last_finish_ms)
    completion_chain = _completion_chain(events, calls, document_tasks)
    counters, by_stage, batches = _generation_work(calls, workers)
    stage_delays = _stage_launch_delays(native_tasks, native_stages)
    job_seconds, document_count, gpu_workers = (
        timing["complete_job_seconds"],
        accepted["document_count"],
        config["execution"]["gpu_workers"],
    )

    stage_fields = {}
    if merge_width > 1:
        stage_fields["realized_chunk_batch_widths"] = dict(
            Counter(
                str(call["statistics"]["batch_width"])
                for call in batches.values()
                if call["statistics"]["stage"] == "chunk"
            )
        )

    result = dict(
        format_version=1,
        complete_job_seconds=job_seconds,
        documents_per_second=document_count / job_seconds,
        source_tokens_per_second=accepted["source_tokens"] / job_seconds,
        documents_per_allocated_gpu_hour=3600
        * document_count
        / (gpu_workers * job_seconds),
        source_tokens=accepted["source_tokens"],
        document_count=document_count,
        allocated_gpus=gpu_workers,
        llm_stage_seconds=(last_finish_ms - first_launch_ms) / 1000,
        llm_stage_driver_launch_ms=first_launch_ms,
        llm_stage_driver_finish_ms=last_finish_ms,
        document_partition_tasks=duration_summary(
            [task["duration_seconds"] for task in task_records]
        ),
        empty_document_partitions=sum(
            not task["document_count"] for task in task_records
        ),
        scheduling_mode=config["execution"].get("scheduling_mode", "document_owned"),
        task_statistics_by_phase={
            phase: duration_summary(
                [
                    task["duration_seconds"]
                    for task in task_records
                    if task["phase"] == phase
                ]
            )
            for phase in sorted({task["phase"] for task in task_records})
        },
        dependency_receipts=[
            event for event in events if event["event"] == "predecessor_received"
        ],
        work=dict(counters),
        work_by_stage={key: dict(value) for key, value in by_stage.items()},
        realized_batch_widths=dict(
            Counter(
                str(batch["statistics"]["batch_width"]) for batch in batches.values()
            )
        ),
        **stage_fields,
        workers=workers,
        document_tasks=task_records,
        host_clock_alignment=alignment,
        call_timeline=timeline,
        driver_wall_vs_monotonic_drift_seconds=(
            timing["finish_wall_time_ns"] - timing["start_wall_time_ns"]
        )
        / 1e9
        - job_seconds,
        driver_phases=timing["phases"],
        stage_submission_to_first_launch_seconds=stage_delays,
        model_initialization=[
            replica["model_identity"] for replica in pool["replicas"]
        ],
        startup_warmup_calls=sum(
            len(replica["warmup_measurements"]) for replica in pool["replicas"]
        ),
        spark_failed_tasks=sum(
            task["Task End Reason"]["Reason"] != "Success"
            for task in native_tasks.values()
        ),
        spark_retried_tasks=sum(
            task["Task Info"]["Attempt"] > 0 for task in native_tasks.values()
        ),
        observed_completion_chain=completion_chain,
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
