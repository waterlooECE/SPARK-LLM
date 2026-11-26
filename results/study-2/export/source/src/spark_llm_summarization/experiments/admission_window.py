"""Matched comparisons of report scheduling within Spark partitions."""

from collections import Counter
from copy import deepcopy
import math

from spark_llm_summarization.artifacts import read_json
from spark_llm_summarization.experiments.sensitivity import (
    index_inference_runs,
    paired_inference_report,
)
from spark_llm_summarization.measurement.metrics import describe
from spark_llm_summarization.measurement.traces import read_events


KIND = "admission_window"
STREAMING_KIND = "document_streaming"
MERGE_BATCHING_KIND = "merge_batching"
HISTORICAL_KIND = "historical_document_streaming"
HISTORICAL_POLICY = "historical_streaming_reference"
MATCHED_KINDS = {KIND, STREAMING_KIND, MERGE_BATCHING_KIND}
KINDS = MATCHED_KINDS | {HISTORICAL_KIND}


def document_schedule_conditions(kind, selected, read):
    """Return the sorted treatment cells, with the windowed baseline first."""
    if kind not in MATCHED_KINDS:
        raise ValueError("Unsupported report scheduling comparison")

    if len(selected) < 2:
        raise ValueError("Select at least two report scheduling conditions")

    for field in ("manifest_sha256", "assignments_sha256"):
        if len({condition[field] for condition in selected}) != 1:
            raise ValueError("Report scheduling must preserve workload and assignments")

    controls, cells = [], {}
    for condition in selected:
        config = deepcopy(read(condition["config"]))
        scheduling_mode = config["execution"].get("scheduling_mode", "document_owned")
        if scheduling_mode != "document_owned":
            raise ValueError(
                "Report scheduling comparisons require document-owned execution"
            )

        batching = config["batching"]
        schedule = batching.pop("document_schedule", "windowed")
        window = batching.pop("max_inflight_documents", None)
        valid_window = type(window) is int and window > 0
        if kind == MERGE_BATCHING_KIND:
            if schedule != "streaming" or window is not None:
                raise ValueError("Compare merge widths with report streaming")

            level = batching.pop("merge_width")
            if type(level) is not int or level < 1:
                raise ValueError("Merge width must be a positive integer")
        elif kind == KIND:
            if schedule != "windowed" or not valid_window:
                raise ValueError(
                    "Window comparisons require positive fixed window sizes"
                )

            level = window
        else:
            if not (
                (schedule == "windowed" and valid_window)
                or (schedule == "streaming" and window is None)
            ):
                raise ValueError("Select a fixed-window baseline and a report stream")

            level = schedule

        if level in cells:
            raise ValueError("Report scheduling comparison has duplicate treatments")

        controls.append(config)
        cells[level] = condition["id"]

    if any(config != controls[0] for config in controls):
        raise ValueError("Report scheduling comparison changes fixed execution controls")

    if kind == STREAMING_KIND:
        if set(cells) != {"windowed", "streaming"}:
            raise ValueError("Select a fixed-window baseline and a report stream")

        return {schedule: cells[schedule] for schedule in ("windowed", "streaming")}

    if kind == MERGE_BATCHING_KIND and 1 not in cells:
        raise ValueError("Merge batching needs a streaming width-one baseline")

    return dict(sorted(cells.items()))


def document_schedule_pairs(kind, selected, read):
    cells = document_schedule_conditions(kind, selected, read)
    baseline, *candidates = cells.values()
    return [(baseline, candidate) for candidate in candidates]


def validate_historical_streaming(selected, read):
    """A historical comparison schedules only the streaming condition."""
    if len(selected) != 1:
        raise ValueError("Select one historical streaming treatment")

    batching = read(selected[0]["config"])["batching"]
    if batching.get("document_schedule") != "streaming" or batching["chunk_width"] != 15:
        raise ValueError("The selected historical baseline is for width-15 report streaming")


def historical_streaming_reference(plan, read):
    """Verify the archived comparison uses the same controls and assigned reports."""
    if (
        len(plan["comparisons"]) != 1
        or plan["comparisons"][0]["kind"] != HISTORICAL_KIND
        or len(plan["conditions"]) != 1
        or plan["repetitions"] != 3
        or "historical_baseline" not in plan
    ):
        raise ValueError("Freeze three streaming jobs with their historical baseline")

    (condition,) = plan["conditions"]
    validate_historical_streaming([condition], read)
    baseline = read(plan["historical_baseline"]["path"])
    config = deepcopy(read(condition["config"]))
    config["batching"].pop("document_schedule")
    config["batching"]["max_inflight_documents"] = 2
    matches = (
        baseline["format_version"] == 1
        and baseline["config"] == config
        and baseline["manifest_sha256"] == condition["manifest_sha256"]
        and baseline["assignments_sha256"] == condition["assignments_sha256"]
        and baseline["campaign_id"] != plan.get("campaign_id")
    )
    if not matches:
        raise ValueError("Archived fixed-window controls differ from the streaming plan")

    timings = baseline["timings"]
    if (
        sorted(row["repetition"] for row in timings) != [1, 2, 3]
        or len({row["run_id"] for row in timings}) != 3
        or any(
            not math.isfinite(row["complete_job_seconds"])
            or row["complete_job_seconds"] <= 0
            for row in timings
        )
    ):
        raise ValueError("Historical comparison requires three valid saved timings")

    reference = baseline["reference_output"]
    documents = reference["per_document"]
    if (
        len({row["document_id"] for row in documents}) != len(documents)
        or len(documents) != condition["document_count"]
        or reference["run_id"] not in {row["run_id"] for row in timings}
        or reference["run_id"] in {row["run_id"] for row in plan["order"]}
    ):
        raise ValueError("Archived reference output differs from the planned workload")

    return baseline


def historical_streaming_performance(plan, rows, directory):
    """Summarize the accepted historical and streaming timings separately."""
    baseline = historical_streaming_reference(plan, lambda path: read_json(directory / path))
    accepted = []
    for run in rows:
        if run["state"] != "success":
            continue

        pool = read_json(directory / run["result"] / "worker-pool.json")
        observed = {row["model_identity"]["gpu_uuid"] for row in pool["replicas"]}
        if observed != {baseline["gpu_uuid"]}:
            raise ValueError("Streaming used a different physical GPU from the saved baseline")

        if run["plan_sha256"] != baseline["merge_graph_sha256"]:
            raise ValueError("Streaming changed the saved baseline's merge graph")

        accepted.append(run["complete_job_seconds"])

    fixed = describe([row["complete_job_seconds"] for row in baseline["timings"]])
    streaming = describe(accepted)
    complete = len(accepted) == len(plan["order"])
    return dict(
        baseline_campaign=baseline["campaign_id"],
        baseline_runs=baseline["timings"],
        baseline_complete_job_seconds=fixed,
        streaming_complete_job_seconds=streaming,
        complete=complete,
        ratio_of_medians=fixed["median"] / streaming["median"] if complete else None,
        interpretation="Historical and streaming timings were measured in separate cohorts.",
    )


def admission_window_evidence(result, *, merge_batching=False):
    """Summarize per-run waits and final outputs from accepted traces."""
    session = read_json(result / "raw/session.json")
    session["directory"] = str(result / "raw")
    plans = read_json(result / "plans.json")
    events = read_events(session)
    calls = {
        row["call_id"]: row
        for row in events
        if row["event"] == "call_completed"
    }
    final_calls = {
        document: calls[f"{document}/{plan['final_node_id']}"]["statistics"]
        for document, plan in plans.items()
    }
    merge_waits = [
        (row["dispatch_ns"] - row["dependency_ready_ns"]) / 1e9
        for row in calls.values()
        if row["statistics"]["stage"] == "merge"
    ]
    document_starts = {
        row["document_id"]: row["monotonic_ns"]
        for row in events
        if row["event"] == "document_started"
    }
    document_durations = [
        (row["monotonic_ns"] - document_starts[row["document_id"]]) / 1e9
        for row in events
        if row["event"] == "document_completed"
    ]

    host_memory = read_json(result / "host-memory.json")
    driver_checkpoints = [
        row for row in host_memory["driver_checkpoints"] if row["inside_complete_job"]
    ]
    worker_checkpoints = [
        row["memory"] for row in host_memory["worker_records"]["checkpoints"]
    ]
    peak_rss = {}
    for process, checkpoints in (
        ("driver_python", driver_checkpoints),
        ("worker_python", worker_checkpoints),
    ):
        peaks = [
            row["process_lifetime_max_rss_bytes"]
            for row in checkpoints
            if row["status"] == "available"
        ]
        peak_rss[process] = max(peaks, default=None)

    evidence = dict(
        merge_ready_to_dispatch_seconds=describe(merge_waits),
        document_elapsed_seconds=describe(document_durations),
        final_generated_tokens=describe(
            [row["generated_tokens"] for row in final_calls.values()]
        ),
        final_cap_hits=sum(row["hit_token_cap"] for row in final_calls.values()),
        peak_process_rss_bytes=peak_rss,
    )

    if merge_batching:
        batch_widths = {"chunk": {}, "merge": {}}
        for row in calls.values():
            stats = row["statistics"]
            batch_widths[stats["stage"]][row["batch_id"]] = stats["batch_width"]

        for stage, batches in batch_widths.items():
            evidence[f"{stage}_batch_widths"] = dict(Counter(batches.values()))
            evidence[f"{stage}_batches"] = len(batches)

    return evidence


def document_schedule_reports(kind, plan, rows, read):
    """Pair accepted repetitions with their fresh report scheduling baseline."""
    conditions = {condition["id"]: condition for condition in plan["conditions"]}
    reports = []

    for group in plan.get("comparisons", []):
        if group["kind"] != kind:
            continue

        selected = [conditions[identifier] for identifier in group["conditions"]]
        cells = document_schedule_conditions(kind, selected, read)
        configs = {condition["id"]: read(condition["config"]) for condition in selected}
        successful, states = index_inference_runs(rows, configs)
        if len({run["plan_sha256"] for run in successful.values()}) > 1:
            raise ValueError("Report scheduling changed the processing graph")

        (baseline_level, baseline_id), *candidates = cells.items()
        level_name = {
            KIND: "window",
            STREAMING_KIND: "schedule",
            MERGE_BATCHING_KIND: "merge_width",
        }[kind]
        contrasts = []
        for level, identifier in candidates:
            contrast = paired_inference_report(
                baseline_id,
                identifier,
                successful=successful,
                states=states,
                repetitions=plan["repetitions"],
                configs=configs,
            )
            contrasts.append({f"candidate_{level_name}": level, **contrast})

        reports.append(
            {
                "id": group["id"],
                "condition_ids": group["conditions"],
                f"{level_name}s": list(cells),
                f"baseline_{level_name}": baseline_level,
                "complete": len(successful) == len(selected) * plan["repetitions"],
                "contrasts": contrasts,
            }
        )

    return reports
