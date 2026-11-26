"""Matched batching interactions and partition-count comparisons from accepted runs."""

from collections import Counter
from copy import deepcopy

from spark_llm_summarization.measurement.metrics import describe
from spark_llm_summarization.config import weight_format


KINDS = {"batching_interaction", "partition_count"}


def treatment_level(kind, config):
    if kind == "batching_interaction":
        return config["batching"]["chunk_width"]

    if kind == "partition_count":
        return config["execution"]["partitions"]

    raise ValueError("Unsupported sensitivity comparison")


def validate_sensitivity(kind, selected, read):
    """Require A/B at two levels, changing only the named treatment."""
    if kind not in KINDS or len(selected) != 4:
        raise ValueError(
            "Sensitivity comparisons require four A/B conditions at two levels"
        )

    controls, cells = [], []

    for condition in selected:
        config = deepcopy(read(condition["config"]))
        execution = config["execution"]
        policy = execution.pop("partition_policy")
        level = treatment_level(kind, config)

        if (
            policy not in {"equal_count", "token_balanced"}
            or policy != condition["policy"]
        ):
            raise ValueError("Sensitivity comparisons require the A/B policies")

        if (
            execution["gpu_workers"] != condition["gpu_workers"]
            or execution["partitions"] != condition["partitions"]
        ):
            raise ValueError(
                "Condition metadata differs from resolved execution controls"
            )

        if execution.get("scheduling_mode", "document_owned") != "document_owned":
            raise ValueError("These comparisons use document-owned execution")

        if kind == "batching_interaction":
            del config["batching"]["chunk_width"]
        else:
            del execution["partitions"]
            width = config["batching"]["chunk_width"]
            if type(width) is not int or width < 1:
                raise ValueError(
                    "Partition-count comparisons need a positive fixed width"
                )

        controls.append(config)
        cells.append((policy, level))

    if len({condition["manifest_sha256"] for condition in selected}) != 1:
        raise ValueError(
            "Sensitivity comparisons must use exactly the same input manifest"
        )

    if any(config != controls[0] for config in controls):
        raise ValueError(
            "Sensitivity comparison changes fixed execution/inference controls"
        )

    levels = sorted({level for _, level in cells})

    if len(levels) != 2 or Counter(cells) != Counter(
        (policy, level)
        for policy in ("equal_count", "token_balanced")
        for level in levels
    ):
        raise ValueError("Select one A/B condition at each of two treatment levels")

    baseline = (
        1 if kind == "batching_interaction" else controls[0]["execution"]["gpu_workers"]
    )

    if levels[0] != baseline or levels[1] <= baseline:
        raise ValueError(
            "Compare width one with a higher width, or K=p with a larger K"
        )

    return levels


def partition_count_requirements(plan, read):
    """Declare same-K A/B and same-policy cross-K pairs before results exist."""
    conditions = {condition["id"]: condition for condition in plan["conditions"]}
    pairs = {}
    for group in plan.get("comparisons", []):
        if group["kind"] != "partition_count":
            continue

        selected = [conditions[identifier] for identifier in group["conditions"]]
        levels = validate_sensitivity("partition_count", selected, read)
        cells = {}
        for condition in selected:
            level = read(condition["config"])["execution"]["partitions"]
            cells[(condition["policy"], level)] = condition["id"]
        condition_pairs = [
            (cells["equal_count", level], cells["token_balanced", level])
            for level in levels
        ]
        condition_pairs.extend(
            (cells[policy, levels[0]], cells[policy, levels[1]])
            for policy in ("equal_count", "token_balanced")
        )
        for baseline, candidate in condition_pairs:
            for repetition in range(1, plan["repetitions"] + 1):
                pair = (
                    f"r{repetition:03d}-{baseline}",
                    f"r{repetition:03d}-{candidate}",
                )
                pairs.setdefault(frozenset(pair), list(pair))

    if not pairs:
        raise ValueError("Declare partition-count comparisons before scoring")

    return dict(
        format_version=1,
        name="partition-count-output-comparisons",
        campaign_id=plan["campaign_id"],
        policy="identical_summary_text",
        comparisons=list(pairs.values()),
    )


def chunk_batch_evidence(row, requested_width):
    """Validate the realized chunk widths, including historical mixed histograms."""
    stage_evidence = row.get("admission_window_evidence", {})
    chunk_widths = row.get(
        "realized_chunk_batch_widths", stage_evidence.get("chunk_batch_widths")
    )
    source = row["realized_batch_widths"] if chunk_widths is None else chunk_widths
    histogram = {int(width): count for width, count in source.items()}

    if any(
        width < 1 or type(count) is not int or count < 0
        for width, count in histogram.items()
    ):
        raise ValueError("Invalid physical batch histogram")

    if chunk_widths is None:
        histogram[1] = histogram.get(1, 0) - row["work"].get("merge_calls", 0)

        if histogram[1] < 0:
            raise ValueError("Batch histogram does not cover the scalar merge calls")

    histogram = {width: count for width, count in histogram.items() if count}

    if (
        not histogram
        or max(histogram) > requested_width
        or sum(width * count for width, count in histogram.items())
        != row["work"]["chunk_calls"]
    ):
        raise ValueError(
            "Physical chunk batches differ from the required call count or width limit"
        )

    return dict(
        chunk_batch_histogram={
            str(width): histogram[width] for width in sorted(histogram)
        },
        achieved_max_chunk_width=max(histogram),
        full_chunk_batches=histogram.get(requested_width, 0),
        partial_chunk_batches=sum(
            count for width, count in histogram.items() if width < requested_width
        ),
    )


def sensitivity_reports(plan, rows, read):
    conditions = {condition["id"]: condition for condition in plan["conditions"]}
    results = {"batching_interaction": [], "partition_count": []}

    for group in plan.get("comparisons", []):
        kind = group["kind"]

        if kind not in KINDS:
            continue

        selected = [conditions[identifier] for identifier in group["conditions"]]
        levels = validate_sensitivity(kind, selected, read)
        configs = {condition["id"]: read(condition["config"]) for condition in selected}
        repetitions, incomplete = [], []
        for repetition in range(1, plan["repetitions"] + 1):
            successful = [
                row
                for row in rows
                if row["condition_id"] in configs
                and row["repetition"] == repetition
                and row["state"] == "success"
            ]
            ids = [row["condition_id"] for row in successful]

            if len(ids) != len(set(ids)):
                raise ValueError(
                    "Duplicate successful condition in a matched repetition"
                )

            if len(successful) != 4:
                incomplete.append(
                    dict(
                        repetition=repetition,
                        unavailable_conditions=sorted(set(configs) - set(ids)),
                    )
                )
                continue

            if len({row["plan_sha256"] for row in successful}) != 1:
                raise ValueError("Sensitivity comparison changed the processing graph")

            cells = {}
            for row in successful:
                level = treatment_level(kind, configs[row["condition_id"]])
                cell = dict(
                    run_id=row["run_id"],
                    condition_id=row["condition_id"],
                    policy=row["policy"],
                    treatment_level=level,
                    complete_job_seconds=row["complete_job_seconds"],
                    work=row["work"],
                    rouge_l_f1=row["rouge_l_f1"],
                    task_max_to_median=row["task_max_to_median"],
                )

                if kind == "batching_interaction":
                    cell.update(chunk_batch_evidence(row, level))
                elif configs[row["condition_id"]]["batching"]["chunk_width"] > 1:
                    width = configs[row["condition_id"]]["batching"]["chunk_width"]
                    cell["requested_chunk_width"] = width
                    cell.update(chunk_batch_evidence(row, width))

                    if "work_aware_performance" in row:
                        cell["work_aware_performance"] = {
                            "documents_per_second": row["documents_per_second"],
                            "source_tokens_per_second": row["source_tokens_per_second"],
                            "documents_per_allocated_gpu_hour": row[
                                "documents_per_allocated_gpu_hour"
                            ],
                            **row["work_aware_performance"],
                        }

                    if "start_wall_time_ns" in row:
                        cell["start_wall_time_ns"] = row["start_wall_time_ns"]

                cells[(row["policy"], level)] = cell

            base = (
                cells[("equal_count", levels[0])]["complete_job_seconds"]
                - cells[("token_balanced", levels[0])]["complete_job_seconds"]
            )
            treatment = (
                cells[("equal_count", levels[1])]["complete_job_seconds"]
                - cells[("token_balanced", levels[1])]["complete_job_seconds"]
            )
            result = dict(
                repetition=repetition,
                cells=list(cells.values()),
                policy_benefit_base_seconds=base,
                policy_benefit_treatment_seconds=treatment,
                change_in_policy_benefit_seconds=treatment - base,
                output_hashes_equal=len(
                    {tuple(sorted(row["output_hashes"].items())) for row in successful}
                )
                == 1,
            )

            if kind == "partition_count":
                result["seconds_saved_by_more_partitions"] = {
                    policy: cells[(policy, levels[0])]["complete_job_seconds"]
                    - cells[(policy, levels[1])]["complete_job_seconds"]
                    for policy in ("equal_count", "token_balanced")
                }
                if all("start_wall_time_ns" in cell for cell in cells.values()):
                    result["same_k_policy_start_gap_seconds"] = {
                        str(level): abs(
                            cells[("equal_count", level)]["start_wall_time_ns"]
                            - cells[("token_balanced", level)]["start_wall_time_ns"]
                        )
                        / 1e9
                        for level in levels
                    }
                    result["cross_k_start_gap_seconds"] = {
                        policy: abs(
                            cells[(policy, levels[0])]["start_wall_time_ns"]
                            - cells[(policy, levels[1])]["start_wall_time_ns"]
                        )
                        / 1e9
                        for policy in ("equal_count", "token_balanced")
                    }

            repetitions.append(result)

        report = dict(
            id=group["id"],
            condition_ids=group["conditions"],
            treatment_levels=levels,
            expected_repetitions=plan["repetitions"],
            completed_repetitions=len(repetitions),
            complete=len(repetitions) == plan["repetitions"],
            repetitions=repetitions,
            incomplete_repetitions=incomplete,
            change_in_policy_benefit_seconds=describe(
                [row["change_in_policy_benefit_seconds"] for row in repetitions]
            ),
            interpretation="Policy benefit is T(equal-count)-T(token-balanced). Positive change means the higher treatment level strengthens the measured token-balancing benefit. Timing alone does not establish equal generated work or quality.",
        )

        if kind == "batching_interaction":
            report["interaction_definition"] = "(T(A,high)-T(B,high))-(T(A,1)-T(B,1))"
        else:
            report["seconds_saved_by_more_partitions"] = {
                policy: describe(
                    [
                        row["seconds_saved_by_more_partitions"][policy]
                        for row in repetitions
                    ]
                )
                for policy in ("equal_count", "token_balanced")
            }
            width = configs[selected[0]["id"]]["batching"]["chunk_width"]
            if width > 1:
                report["fixed_chunk_width"] = width
                report["interpretation"] += (
                    " Chunk width is fixed across K. Partition membership can change "
                    "batch partners, achieved widths, padding and generated text; "
                    "retain the per-cell batching and work evidence. Cross-K "
                    "partners share a repetition but need not be adjacent; "
                    "reported start gaps use the original driver wall clock."
                )

        results[kind].append(report)

    return results


def index_inference_runs(rows, condition_ids):
    """Index selected repetitions without replacing failed or duplicate records."""
    selected = set(condition_ids)
    successful, states = {}, {}

    for row in rows:
        if row["condition_id"] not in selected:
            continue

        key = row["condition_id"], row["repetition"]

        if key in states:
            raise ValueError("Duplicate condition in an inference repetition")

        states[key] = row["state"]

        if row["state"] == "success":
            successful[key] = row

    return successful, states


def inference_cell(row, config):
    width = config["batching"]["chunk_width"]

    return dict(
        run_id=row["run_id"],
        condition_id=row["condition_id"],
        weight_format=weight_format(config),
        chunk_source_tokens=config["chunking"]["max_source_tokens"],
        requested_chunk_width=width,
        complete_job_seconds=row["complete_job_seconds"],
        plan_sha256=row["plan_sha256"],
        work=row["work"],
        work_by_stage=row["work_by_stage"],
        worker_memory_peaks=row["worker_memory_peaks"],
        rouge_l_f1=row["rouge_l_f1"],
        human_review_status=row["human_review_status"],
        **chunk_batch_evidence(row, width),
    )


def paired_inference_report(
    baseline_id, candidate_id, *, successful, states, repetitions, configs
):
    """Retain matched work, quality and memory without substituting missing runs."""
    contrasts, incomplete = [], []

    for repetition in range(1, repetitions + 1):
        baseline = successful.get((baseline_id, repetition))
        candidate = successful.get((candidate_id, repetition))

        if baseline is None or candidate is None:
            incomplete.append(
                dict(
                    repetition=repetition,
                    unavailable_conditions={
                        identifier: states.get((identifier, repetition), "pending")
                        for identifier in (baseline_id, candidate_id)
                        if (identifier, repetition) not in successful
                    },
                )
            )
            continue

        contrasts.append(
            dict(
                repetition=repetition,
                baseline=inference_cell(baseline, configs[baseline_id]),
                candidate=inference_cell(candidate, configs[candidate_id]),
                seconds_saved=baseline["complete_job_seconds"]
                - candidate["complete_job_seconds"],
                speedup=baseline["complete_job_seconds"]
                / candidate["complete_job_seconds"],
                rouge_l_f1_difference=candidate["rouge_l_f1"] - baseline["rouge_l_f1"],
                output_hashes_equal=baseline["output_hashes"]
                == candidate["output_hashes"],
                processing_graph_equal=baseline["plan_sha256"]
                == candidate["plan_sha256"],
            )
        )

    return dict(
        baseline_condition=baseline_id,
        candidate_condition=candidate_id,
        expected_repetitions=repetitions,
        completed_repetitions=len(contrasts),
        complete=len(contrasts) == repetitions,
        repetitions=contrasts,
        incomplete_repetitions=incomplete,
        seconds_saved=describe([row["seconds_saved"] for row in contrasts]),
        speedup=describe([row["speedup"] for row in contrasts]),
    )
