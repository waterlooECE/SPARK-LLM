"""Matched document-owned and independent-chunk execution comparisons."""

from collections import Counter
from copy import deepcopy
import math
from pathlib import Path

from spark_llm_summarization.artifacts import read_json
from spark_llm_summarization.execution.chunks import restore_summaries
from spark_llm_summarization.experiments.sensitivity import (
    index_inference_runs,
    paired_inference_report,
)
from spark_llm_summarization.models import ChunkSummary
from spark_llm_summarization.measurement.metrics import read_spark_events


KIND = "execution_policy"
MODES = ("document_owned", "independent_chunks")
EXECUTION_PHASE = "spark_repartition_and_document_execution"


def validate_execution_policy(selected, read):
    """Allow only scheduling mode to change within one fixed A or B treatment."""
    if len(selected) != 2:
        raise ValueError("Execution-policy comparisons require exactly two conditions")

    controls, modes = [], {}
    for condition in selected:
        config = deepcopy(read(condition["config"]))
        execution = config["execution"]
        mode = execution.pop("scheduling_mode", "document_owned")

        if mode not in MODES or mode in modes:
            raise ValueError(
                "Select one document-owned and one independent-chunk condition"
            )

        if (
            execution["partition_policy"] not in {"equal_count", "token_balanced"}
            or execution["partition_policy"] != condition["policy"]
            or execution["gpu_workers"] != condition["gpu_workers"]
            or execution["partitions"] != condition["partitions"]
        ):
            raise ValueError("Execution condition metadata differs from its controls")

        controls.append(config)
        modes[mode] = condition["id"]

    if controls[0] != controls[1]:
        raise ValueError(
            "Execution comparison changes fixed placement/inference controls"
        )

    if any(
        len({condition[key] for condition in selected}) != 1
        for key in ("manifest_sha256", "assignments_sha256")
    ):
        raise ValueError("Execution comparison changes source or merge placement")

    if len({condition.get("stage") for condition in selected}) != 1:
        raise ValueError("Execution-policy partners must be in the same campaign stage")

    return modes


def _shuffle_bytes(tasks, direction):
    group = "Shuffle Read Metrics" if direction == "read" else "Shuffle Write Metrics"
    keys = (
        ("Remote Bytes Read", "Local Bytes Read")
        if direction == "read" else ("Shuffle Bytes Written",)
    )
    values = [task["native_metrics"].get(group, {}) for task in tasks]

    if any(any(key not in value for key in keys) for value in values):
        return None

    return sum(value[key] for value in values for key in keys)


def _native_execution_stages(result, tasks):
    native, stages = read_spark_events(result / "raw/spark-events")
    pending = {task["task"]["stage_id"] for task in tasks}
    selected, missing = {}, []

    while pending:
        stage = pending.pop()

        if stage in selected:
            continue

        info = stages.get(stage)
        selected[stage] = []

        if info is None:
            missing.append(stage)
        else:
            pending.update(info["Parent IDs"])

        for (stage_id, _), row in native.items():
            if stage_id == stage:
                task = row["Task Info"]
                selected[stage].append(dict(
                    launch_time_ms=task["Launch Time"],
                    finish_time_ms=task["Finish Time"],
                    native_metrics=row["Task Metrics"],
                ))

    evidence = {}
    all_tasks = []
    for stage, local in sorted(selected.items()):
        if not local:
            continue

        all_tasks.extend(local)
        evidence[str(stage)] = dict(
            task_count=len(local),
            launch_ms=min(task["launch_time_ms"] for task in local),
            finish_ms=max(task["finish_time_ms"] for task in local),
            shuffle_read_bytes=_shuffle_bytes(local, "read"),
            shuffle_write_bytes=_shuffle_bytes(local, "write"),
        )

    return evidence, sorted(missing), all_tasks


def _destinations(result, mode, count):
    """Validate placement and return destinations in their recorded order."""
    partition_results = read_json(result / "partition-results.json")
    assignments = read_json(result / "assignments.json")["assignments"]
    plans = read_json(result / "plans.json")
    phases = ("document",) if mode == "document_owned" else ("chunks", "merges")

    if Counter(
        (partition_result.get("phase", "document"), partition_result["partition_id"])
        for partition_result in partition_results
    ) != Counter((phase, index) for phase in phases for index in range(count)):
        raise ValueError(
            "Physical partition results do not cover required execution stages"
        )

    expected_phase = "merges" if mode == "independent_chunks" else "document"
    destination_partitions = [
        partition_result
        for partition_result in partition_results
        if partition_result.get("phase", "document") == expected_phase
    ]
    expected_destinations = Counter(
        (assignment["document_id"], assignment["partition_id"])
        for assignment in assignments
    )
    actual_destinations = Counter()
    for partition_result in destination_partitions:
        for document_id in partition_result["document_ids"]:
            actual_destinations[document_id, partition_result["partition_id"]] += 1

    if actual_destinations != expected_destinations:
        raise ValueError("Execution results changed document/merge placement")

    destinations = []
    for partition_result in destination_partitions:
        for document_id in partition_result["document_ids"]:
            destinations.append(
                dict(
                    document_id=document_id,
                    partition_id=partition_result["partition_id"],
                    host=partition_result["task"]["host"],
                )
            )

    if mode == "document_owned":
        return dict(document_destinations=destinations)

    layout = read_json(result / "chunk-layout.json")
    manifest = read_json(result / "input-manifest.json")
    expected_chunk_order = [
        (document["document_id"], chunk_id)
        for document in manifest["documents"]
        for chunk_id in range(plans[document["document_id"]]["chunk_count"])
    ]
    recorded_chunk_order = [
        (layout_entry["document_id"], layout_entry["chunk_id"])
        for layout_entry in layout
    ]
    source_lengths = {
        document["document_id"]: document["source_token_count"]
        for document in manifest["documents"]
    }
    chunk_source_tokens = read_json(result / "resolved-config.json")["chunking"][
        "max_source_tokens"
    ]

    if recorded_chunk_order != expected_chunk_order or any(
        layout_entry["partition_id"] != index % count
        for index, layout_entry in enumerate(layout)
    ):
        raise ValueError(
            "Independent chunk layout changed source order or destinations"
        )

    if any(
        layout_entry["source_token_count"]
        != min(
            chunk_source_tokens,
            source_lengths[layout_entry["document_id"]]
            - layout_entry["chunk_id"] * chunk_source_tokens,
        )
        for layout_entry in layout
    ):
        raise ValueError(
            "Recorded chunk token counts differ from the source boundaries"
        )

    chunk_partitions = [
        partition_result
        for partition_result in partition_results
        if partition_result["phase"] == "chunks"
    ]
    actual_chunks = Counter()
    for partition_result in chunk_partitions:
        for chunk_summary in partition_result["chunk_summaries"]:
            actual_chunks[
                chunk_summary["document_id"],
                chunk_summary["chunk_id"],
                partition_result["partition_id"],
            ] += 1

    expected_chunks = Counter(
        (entry["document_id"], entry["chunk_id"], entry["partition_id"])
        for entry in layout
    )

    if actual_chunks != expected_chunks:
        raise ValueError("Chunk results do not cover the recorded layout exactly once")

    for partition_result in destination_partitions:
        final_ids = [
            execution["summary"]["document_id"]
            for execution in partition_result["executions"]
        ]

        if final_ids != partition_result["document_ids"]:
            raise ValueError(
                "Regrouped results have missing or duplicate final documents"
            )

        for execution in partition_result["executions"]:
            document_id = execution["summary"]["document_id"]
            chunks = [ChunkSummary(**chunk) for chunk in execution["chunk_summaries"]]
            ordered = restore_summaries(
                document_id, chunks, plans[document_id]["chunk_count"]
            )

            if chunks != list(ordered) or execution["plan"] != plans[document_id]:
                raise ValueError(
                    "Regrouping changed source order or the fixed merge graph"
                )

    chunk_destinations = []
    for partition_result in chunk_partitions:
        for chunk_summary in partition_result["chunk_summaries"]:
            chunk_destinations.append(
                dict(
                    document_id=chunk_summary["document_id"],
                    chunk_id=chunk_summary["chunk_id"],
                    partition_id=partition_result["partition_id"],
                    host=partition_result["task"]["host"],
                )
            )

    return dict(
        merge_destinations=destinations,
        chunk_destinations=chunk_destinations,
    )


def execution_evidence(result: Path, metrics: dict) -> dict:
    """Add stage and destination checks to already revalidated raw run metrics."""
    result = Path(result)
    config = read_json(result / "resolved-config.json")
    mode = config["execution"].get("scheduling_mode", "document_owned")

    if mode not in MODES:
        raise ValueError("Unsupported execution-policy mode")

    count = config["execution"]["partitions"]
    phases = ("document",) if mode == "document_owned" else ("chunks", "merges")
    tasks = metrics["document_tasks"]

    if metrics["scheduling_mode"] != mode or Counter(
        (task["phase"], task["partition_id"]) for task in tasks
    ) != Counter((phase, index) for phase in phases for index in range(count)):
        raise ValueError(
            "Execution evidence is missing a required physical stage/partition"
        )

    timing = read_json(result / "timing.json")
    execution = metrics["driver_phases"][EXECUTION_PHASE]
    start, finish = execution["start_monotonic_ns"], execution["finish_monotonic_ns"]
    native_stages, missing_parents, native_tasks = _native_execution_stages(
        result, tasks
    )
    span = (
        max(task["finish_time_ms"] for task in native_tasks)
        - min(task["launch_time_ms"] for task in native_tasks)
    ) / 1000
    tolerance = 0.002 + abs(metrics["driver_wall_vs_monotonic_drift_seconds"])

    if (
        not math.isfinite(execution["seconds"])
        or execution["seconds"] != (finish - start) / 1e9
        or not (
            timing["start_monotonic_ns"] <= start <= finish
            <= timing["finish_monotonic_ns"]
        )
        or execution["seconds"] + tolerance < span
    ):
        raise ValueError(
            "Complete-job execution timing omits stage/barrier/regrouping work"
        )

    stages = {}
    for phase in phases:
        local = [task for task in tasks if task["phase"] == phase]
        stages[phase] = dict(
            task_count=len(local),
            launch_ms=min(task["launch_time_ms"] for task in local),
            finish_ms=max(task["finish_time_ms"] for task in local),
            shuffle_read_bytes=_shuffle_bytes(local, "read"),
            shuffle_write_bytes=_shuffle_bytes(local, "write"),
        )

    gap = None
    if mode == "independent_chunks":
        gap = (stages["merges"]["launch_ms"] - stages["chunks"]["finish_ms"]) / 1000

        if gap < -0.002:
            raise ValueError("Merge tasks precede the global chunk-stage barrier")

    return dict(
        scheduling_mode=mode,
        execution_phase_seconds=execution["seconds"],
        stages=stages,
        native_execution_stages=native_stages,
        unrecorded_or_cached_parent_stage_ids=missing_parents,
        chunk_to_merge_stage_gap_seconds=gap,
        **_destinations(result, mode, count),
    )


def execution_policy_reports(plan, rows, read):
    """Pair only successful same-repetition runs and retain unavailable partners."""
    conditions = {condition["id"]: condition for condition in plan["conditions"]}
    reports = []

    for group in plan.get("comparisons", []):
        if group["kind"] != KIND:
            continue

        selected = [conditions[identifier] for identifier in group["conditions"]]
        modes = validate_execution_policy(selected, read)
        configs = {condition["id"]: read(condition["config"]) for condition in selected}
        successful, states = index_inference_runs(rows, configs)
        paired = paired_inference_report(
            modes["document_owned"], modes["independent_chunks"],
            successful=successful,
            states=states, repetitions=plan["repetitions"],
            configs=configs,
        )

        for contrast in paired["repetitions"]:
            if not contrast["processing_graph_equal"]:
                raise ValueError(
                    "Execution policy changed the source-derived merge graph"
                )

            baseline, candidate = contrast["baseline"], contrast["candidate"]

            if any(
                baseline["work"].get(key, 0) != candidate["work"].get(key, 0)
                for key in ("chunk_calls", "merge_calls")
            ):
                raise ValueError("Execution policy changed required chunk/merge work")

            for mode, cell in zip(MODES, (baseline, candidate)):
                run = successful[cell["condition_id"], contrast["repetition"]]
                evidence = run["execution_policy_evidence"]

                if evidence["scheduling_mode"] != mode:
                    raise ValueError(
                        "Run execution evidence differs from its treatment"
                    )

                cell["execution"] = evidence
                cell["documents_per_second"] = run["documents_per_second"]

        reports.append(
            dict(
                id=group["id"], condition_ids=group["conditions"],
                policy=selected[0]["policy"], gpu_workers=selected[0]["gpu_workers"],
                partitions=selected[0]["partitions"], **paired,
                interpretation=(
                    "Baseline is document-owned; candidate is independent chunks. "
                    "Positive seconds saved favors independent chunks. "
                    "Complete-job time includes the global chunk barrier, "
                    "regrouping/shuffle and ordered merges. Stage gaps include "
                    "collection and dispatch; they are not isolated transfer costs. "
                    "Native execution stages include executed shuffle ancestors; "
                    "cached or unrecorded parents remain explicit. "
                    "This compares execution policies, not only the distribution unit. "
                    "Missing native shuffle counters remain unknown rather than zero."
                ),
            )
        )

    return reports
