"""Tabular observations and matched contrasts from a freshly validated campaign."""

from collections import defaultdict
from copy import deepcopy

from spark_llm_summarization.artifacts import fingerprint, read_json
from spark_llm_summarization.experiments.analysis import summarize_campaign
from spark_llm_summarization.experiments.runner import load_campaign
from spark_llm_summarization.experiments.performance import work_aware_metrics
from spark_llm_summarization.measurement.metrics import describe
from spark_llm_summarization.config import weight_format


PERFORMANCE = (
    "complete_job_seconds",
    "documents_per_second",
    "source_tokens_per_second",
    "documents_per_allocated_gpu_hour",
    "llm_stage_seconds",
    "rouge_l_f1",
)

WORK_AWARE_METRICS = (
    "work_chunk_calls",
    "work_merge_calls",
    "work_generated_tokens",
    "chunk_generated_tokens",
    "merge_generated_tokens",
    "generated_tokens_per_second",
    "generated_tokens_per_allocated_gpu_second",
    "physical_chunk_batches",
    "achieved_max_chunk_width",
    "mean_chunk_batch_width",
    "full_chunk_batch_percent",
    "partial_chunk_batches",
    "padding_input_slot_percent",
    "inactive_generation_slot_percent",
    "summed_chunk_generation_seconds",
    "chunk_requests_per_generation_second",
    "chunk_generated_tokens_per_generation_second",
    "peak_sampled_device_memory_bytes",
    "pytorch_peak_allocated_bytes",
    "pytorch_peak_reserved_bytes",
    "average_worker_drain_seconds",
    "final_worker_only_seconds",
)

DELAYS = (
    "admission_delay_seconds",
    "queue_wait_seconds",
    "preparation_seconds",
    "gpu_execution_seconds",
    "output_processing_seconds",
)


def _run_ids(row):
    identifiers = [
        row[key]
        for key in (
            "equal_count_run",
            "token_balanced_run",
            "baseline_run",
            "compute_run",
            "run_id",
        )
        if key in row
    ]
    identifiers.extend(cell["run_id"] for cell in row.get("cells", []))
    identifiers.extend(
        row[key]["run_id"] for key in ("baseline", "candidate") if key in row
    )

    return sorted(set(identifiers))


def comparison_points(report, plan):
    """Keep planned levels with n=0; only existing matched repetitions supply values."""
    points = []
    conditions = {row["id"]: row for row in plan["conditions"]}

    def add(kind, identifier, series, level, metric, rows, condition_ids):
        observations = [
            dict(repetition=row["repetition"], value=row[metric], run_ids=_run_ids(row))
            for row in rows
        ]
        point = dict(
            kind=kind,
            comparison_id=identifier,
            series=series,
            level=level,
            metric=metric,
            condition_ids=sorted(condition_ids),
            expected_repetitions=plan["repetitions"],
            complete=len(observations) == plan["repetitions"],
            statistics=describe([row["value"] for row in observations]),
            observations=observations,
        )
        points.append(point)

        return point

    for group in report["policy_comparisons"]:
        level = conditions[group["condition_ids"][0]]["gpu_workers"]
        for metric in (
            "seconds_saved",
            "percent_time_saved",
            "balanced_over_equal_count_speedup",
            "log_time_ratio",
        ):
            point = add(
                "policy",
                group["pair_key"],
                "B versus A",
                level,
                metric,
                group["repetitions"],
                group["condition_ids"],
            )
            point.update(
                {
                    key: group[key]
                    for key in (
                        "manifest_sha256", "profile", "gpu_workers", "partitions"
                    )
                }
            )

    for group in report.get("compute_policy_comparisons", []):
        members = [
            row for row in plan["conditions"] if row["pair_key"] == group["pair_key"]
        ]
        identifier = group["pair_key"] + "-" + group["baseline_policy"]
        for metric in ("seconds_saved", "speedup"):
            add(
                "compute_policy",
                identifier,
                "C versus " + group["baseline_policy"],
                members[0]["gpu_workers"],
                metric,
                group["repetitions"],
                [row["id"] for row in members],
            )

    for group in report["strong_scaling"]:
        for level in sorted(group["by_gpu_count"], key=int):
            rows = [
                row for row in group["repetitions"] if row["gpu_workers"] == int(level)
            ]
            for metric in ("speedup", "efficiency"):
                add(
                    "strong_scaling",
                    group["scaling_key"],
                    conditions[group["condition_ids"][0]]["policy"],
                    int(level),
                    metric,
                    rows,
                    group["condition_ids"],
                )

    for kind, key in (
        ("batching_interaction", "batching_interactions"),
        ("partition_count", "partition_count_sensitivity"),
    ):
        for group in report.get(key, []):
            add(
                kind,
                group["id"],
                "change in B benefit",
                group["treatment_levels"][1],
                "change_in_policy_benefit_seconds",
                group["repetitions"],
                group["condition_ids"],
            )

            if kind == "partition_count":
                for policy in ("equal_count", "token_balanced"):
                    rows = [
                        {
                            **row,
                            "seconds_saved": row["seconds_saved_by_more_partitions"][
                                policy
                            ],
                        }
                        for row in group["repetitions"]
                    ]
                    add(
                        kind,
                        group["id"],
                        policy,
                        group["treatment_levels"][1],
                        "seconds_saved",
                        rows,
                        group["condition_ids"],
                    )

    declared = {
        group["id"]: group["conditions"] for group in plan.get("comparisons", [])
    }

    for group in report["weak_scaling"]:
        members = declared[group["id"]]
        levels = sorted(
            {conditions[identifier]["gpu_workers"] for identifier in members}
        )
        for series in group["series"]:
            for level in levels:
                rows = [
                    row for row in series["repetitions"] if row["gpu_workers"] == level
                ]
                for metric in ("weak_time_efficiency", "time_ratio_to_one_gpu"):
                    add(
                        "weak_scaling",
                        group["id"],
                        series["policy"],
                        level,
                        metric,
                        rows,
                        members,
                    )

    for group in report["workload_size"]:
        for point in group["points"]:
            add(
                "workload_size",
                group["id"],
                "B versus A",
                point["document_count"],
                "seconds_saved_including_overhead",
                point["repetitions"],
                declared[group["id"]],
            )

    for group in report.get("execution_policy_comparisons", []):
        for metric in ("seconds_saved", "speedup"):
            add(
                "execution_policy",
                group["id"],
                "independent chunks versus document-owned",
                group["gpu_workers"],
                metric,
                group["repetitions"],
                group["condition_ids"],
            )

    for group in report.get("scalar_chunk_size", []):
        for contrast in group["contrasts"]:
            for metric in ("seconds_saved", "speedup"):
                add("scalar_chunk_size", group["id"], "Larger scalar input versus declared reference",
                    contrast["source_tokens"], metric, contrast["repetitions"], group["condition_ids"])

    for group in report.get("input_volume", []):
        series_labels = {
            "longer_input": "Longer scalar input versus short scalar baseline",
            "wider_batch": "Short-chunk batching versus width one",
            "equal_source_tokens": "Short-chunk batch versus equal-token scalar input",
        }
        for contrast in group["contrasts"]:
            for metric in ("seconds_saved", "speedup"):
                add(
                    "input_volume_" + contrast["kind"],
                    group["id"],
                    series_labels[contrast["kind"]],
                    contrast["level"],
                    metric,
                    contrast["repetitions"],
                    group["condition_ids"],
                )

    for group in report.get("chunk_size_batching", []):
        for point in group["batching_by_chunk_size"]:
            for metric in ("seconds_saved", "speedup"):
                add(
                    "chunk_batching",
                    group["id"],
                    "higher width versus one",
                    point["chunk_source_tokens"],
                    metric,
                    point["repetitions"],
                    group["condition_ids"],
                )

        for point in group["chunk_size_effects"]:
            series = f"width {point['chunk_width']}; reference {point['reference_chunk_source_tokens']} tokens"
            for metric in ("seconds_saved", "speedup"):
                add(
                    "chunk_size",
                    group["id"],
                    series,
                    point["candidate_chunk_source_tokens"],
                    metric,
                    point["repetitions"],
                    group["condition_ids"],
                )

    for group in report.get("quantization_batching", []):
        for point in group["weight_format_effects"]:
            for metric in ("seconds_saved", "speedup"):
                add(
                    "quantization",
                    group["id"],
                    "NF4 versus FP16 at common width",
                    point["chunk_width"],
                    metric,
                    point["repetitions"],
                    group["condition_ids"],
                )

        for point in group["batching_by_weight_format"]:
            for metric in ("seconds_saved", "speedup"):
                add(
                    "quantization_batching",
                    group["id"],
                    point["weight_format"] + "; reference width one",
                    point["chunk_width"],
                    metric,
                    point["repetitions"],
                    group["condition_ids"],
                )

    return sorted(
        points,
        key=lambda row: (
            row["kind"],
            row["comparison_id"],
            row["metric"],
            row["series"],
            row["level"],
        ),
    )


def _phase_rows(value, *, run_id, prefix=""):
    rows = []
    for key, item in sorted(value.items()):
        name = f"{prefix}.{key}" if prefix else key

        if isinstance(item, dict):
            rows.extend(_phase_rows(item, run_id=run_id, prefix=name))
        elif (key == "seconds" or key.endswith("_seconds")) and type(item) in (
            float,
            int,
        ):
            rows.append(dict(run_id=run_id, phase=name, seconds=item))

    return rows


def source_token_tolerance(selection):
    """Return the largest relative source-token gap allowed between matched profiles.

    Paired selections record that gap directly. Length-targeted families instead
    bound each profile's total relative to one shared target, so two profiles can
    differ by at most (1 + r) / (1 - r) - 1.
    """
    if "pairwise_token_tolerance" in selection:
        return selection["pairwise_token_tolerance"]

    if "relative_token_tolerance" not in selection:
        raise ValueError(
            "Matched workload selection records no source-token tolerance"
        )

    target_tolerance = selection["relative_token_tolerance"]
    return (1 + target_tolerance) / (1 - target_tolerance) - 1


def collect_export_data(campaign):
    """Recheck raw evidence; saved reports are never used as the input authority."""
    plan = load_campaign(campaign)
    report = summarize_campaign(campaign)
    controls, conditions = {}, []

    for identifier, entry in sorted(report["conditions"].items()):
        condition = entry["condition"]
        config = read_json(campaign / condition["config"])
        manifest = read_json(campaign / condition["manifest"])
        controls[identifier] = dict(
            condition_id=identifier,
            policy=condition["policy"],
            profile=condition["profile"],
            manifest_sha256=condition["manifest_sha256"],
            document_count=condition["document_count"],
            source_tokens=condition["source_tokens"],
            gpu_workers=condition["gpu_workers"],
            partitions=condition["partitions"],
            chunk_width=config["batching"]["chunk_width"],
            chunk_source_tokens=config["chunking"]["max_source_tokens"],
            scheduling_mode=config["execution"].get(
                "scheduling_mode", "document_owned"
            ),
            precision=config["model"]["precision"],
            weight_format=weight_format(config),
            startup_mode=config["startup"]["mode"],
            max_inflight_documents=config["batching"].get("max_inflight_documents"),
            source_length_cv=manifest["statistics"]["length_cv"],
        )

        if (
            condition["profile"] in {"low", "moderate", "high"}
            and "target_cvs" in manifest["selection"]
        ):
            fixed = deepcopy(config)
            del fixed["execution"]["partition_policy"]
            controls[identifier]["heterogeneity_key"] = fingerprint(
                dict(
                    config=fixed,
                    selection=manifest["selection"],
                    index=manifest.get("corpus_index_sha256"),
                )
            )[:20]
            controls[identifier]["source_token_tolerance"] = source_token_tolerance(
                manifest["selection"]
            )

        conditions.append(
            dict(
                **controls[identifier],
                expected_repetitions=entry["expected_repetitions"],
                completed_repetitions=entry["completed_repetitions"],
                complete=entry["complete"],
                states=entry["states"],
                statistics=entry["statistics"],
            )
        )

        if "stage" in condition:
            controls[identifier]["campaign_stage"] = condition["stage"]
            conditions[-1]["campaign_stage"] = condition["stage"]

    runs, workers, phases, batches, dependencies, stages = [], [], [], [], [], []
    diagnostics_by_condition = defaultdict(list)

    for row in report["runs"]:
        base = dict(
            run_id=row["run_id"],
            repetition=row["repetition"],
            order_index=row["order_index"],
            state=row["state"],
            attempt_count=row["attempt_count"],
            error=row.get("error"),
            **controls[row["condition_id"]],
        )

        if row["state"] != "success":
            runs.append(base)
            continue

        metrics = read_json(campaign / row["result"] / "metrics.json")
        work_context = work_aware_metrics(
            metrics, controls[row["condition_id"]]["chunk_width"]
        )
        run = dict(
            **base,
            **{key: row[key] for key in PERFORMANCE},
            human_review_status=row["human_review_status"],
            task_max_to_median=row["task_max_to_median"],
            result=row["result"],
            **{"work_" + key: value for key, value in metrics["work"].items()},
            **work_context,
        )
        for key in (
            "chunk_calls",
            "merge_calls",
            "padding_tokens",
            "eos_inactive_slots",
        ):
            run.setdefault("work_" + key, 0)

        runs.append(run)
        stages.extend(
            dict(run_id=row["run_id"], stage=stage, **values)
            for stage, values in sorted(metrics["work_by_stage"].items())
        )
        for host, values in sorted(metrics["workers"].items()):
            workers.append(
                dict(
                    run_id=row["run_id"],
                    condition_id=row["condition_id"],
                    host=host,
                    **values,
                )
            )

        phases.extend(_phase_rows(metrics["driver_phases"], run_id=row["run_id"]))
        for width, count in work_context["chunk_batch_histogram"].items():
            batches.append(
                dict(
                    run_id=row["run_id"],
                    condition_id=row["condition_id"],
                    requested_width=controls[row["condition_id"]]["chunk_width"],
                    actual_width=int(width),
                    physical_chunk_batches=count,
                )
            )

        chain = metrics["observed_completion_chain"]
        for call in chain["latest_predecessor_chain"]:
            dependencies.append(
                dict(
                    run_id=row["run_id"],
                    call_id=call["call_id"],
                    **{key: call[key] for key in DELAYS},
                )
            )

        tasks = [
            dict(
                host=task["task"]["host"],
                partition_id=task["partition_id"],
                phase=task["phase"],
                launch_time_ms=task["launch_time_ms"],
                finish_time_ms=task["finish_time_ms"],
            )
            for task in metrics["document_tasks"]
        ]
        diagnostics_by_condition[row["condition_id"]].append(
            dict(
                run_id=row["run_id"],
                condition_id=row["condition_id"],
                repetition=row["repetition"],
                complete_job_seconds=row["complete_job_seconds"],
                tasks=tasks,
                gpu_hosts=sorted(
                    identity["host"] for identity in metrics["model_initialization"]
                ),
                gpu_intervals=[
                    dict(
                        call_id=call["call_id"],
                        host=call["host"],
                        start=call["timestamps"]["gpu_start_ns"][
                            "driver_seconds_interval"
                        ],
                        end=call["timestamps"]["gpu_end_ns"]["driver_seconds_interval"],
                    )
                    for call in metrics["call_timeline"]
                ],
                observed_chain=chain["latest_predecessor_chain"],
                terminal_document_id=chain["terminal_document_id"],
            )
        )

    for condition in conditions:
        successful = [
            run
            for run in runs
            if run["condition_id"] == condition["condition_id"]
            and run["state"] == "success"
        ]
        condition["work_aware_statistics"] = {
            metric: describe(
                [run[metric] for run in successful if run[metric] is not None]
            )
            for metric in WORK_AWARE_METRICS
        }

    diagnostics = []

    for identifier, candidates in sorted(diagnostics_by_condition.items()):
        median = describe([row["complete_job_seconds"] for row in candidates])["median"]
        diagnostics.append(
            min(
                candidates,
                key=lambda row: (
                    abs(row["complete_job_seconds"] - median),
                    row["repetition"],
                    row["run_id"],
                ),
            )
        )

    data = dict(
        campaign_id=report["campaign_id"],
        purpose=report["purpose"],
        complete=report["complete"],
        conditions=conditions,
        runs=runs,
        comparisons=comparison_points(report, plan),
        workers=workers,
        phases=phases,
        batches=batches,
        dependencies=dependencies,
        stages=stages,
        diagnostics=diagnostics,
    )

    if "analysis_plan" in plan:
        data["analysis_plan"] = plan["analysis_plan"]

    return report, data
