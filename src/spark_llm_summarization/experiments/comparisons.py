"""Controlled workload-size and weak-scaling comparisons and reporting statistics."""

from collections import Counter
from copy import deepcopy
import re

from spark_llm_summarization.experiments.sensitivity import KINDS, validate_sensitivity
from spark_llm_summarization.experiments.admission_window import (
    HISTORICAL_KIND,
    KINDS as DOCUMENT_SCHEDULE_KINDS,
    document_schedule_conditions,
    validate_historical_streaming,
)
from spark_llm_summarization.experiments.chunk_sizes import (
    KIND as CHUNK_SIZE_KIND,
    INPUT_VOLUME_KIND,
    SCALAR_KIND,
    validate_chunk_sizes,
    validate_input_volume,
    validate_scalar_sizes,
)
from spark_llm_summarization.experiments.quantization import (
    KIND as QUANTIZATION_KIND,
    validate_quantization,
)
from spark_llm_summarization.experiments.execution_policy import (
    KIND as EXECUTION_POLICY_KIND,
    validate_execution_policy,
)
from spark_llm_summarization.measurement.metrics import describe


def validate_comparisons(groups, conditions, read):
    by_id = {condition["id"]: condition for condition in conditions}
    result, seen = [], set()

    for group in groups:
        fields = {"id", "kind", "conditions"}
        if group.get("kind") == INPUT_VOLUME_KIND:
            fields.add("unmatched_batch_widths")

        if (
            set(group) - fields
            or not {"id", "kind", "conditions"} <= set(group)
            or group["kind"]
            not in {
                "workload_size",
                "weak_scaling",
                CHUNK_SIZE_KIND,
                QUANTIZATION_KIND,
                EXECUTION_POLICY_KIND,
                INPUT_VOLUME_KIND,
                SCALAR_KIND,
            }
            | KINDS
            | DOCUMENT_SCHEDULE_KINDS
        ):
            raise ValueError("Declare a supported comparison kind")

        name, identifiers = group["id"], group["conditions"]

        if (
            not isinstance(name, str)
            or not re.fullmatch("[a-z][a-z0-9_-]{0,63}", name)
            or name in seen
        ):
            raise ValueError("Comparison IDs must be unique lowercase labels")

        seen.add(name)

        if (
            not identifiers
            or len(set(identifiers)) != len(identifiers)
            or any(identifier not in by_id for identifier in identifiers)
        ):
            raise ValueError("Comparison contains missing or duplicate condition IDs")

        selected = [by_id[identifier] for identifier in identifiers]

        if group["kind"] == HISTORICAL_KIND:
            validate_historical_streaming(selected, read)
            result.append(deepcopy(group))
            continue

        if group["kind"] in DOCUMENT_SCHEDULE_KINDS:
            document_schedule_conditions(group["kind"], selected, read)
            result.append(deepcopy(group))
            continue

        if group["kind"] == SCALAR_KIND:
            validate_scalar_sizes(selected, read)
            result.append(deepcopy(group))
            continue

        if group["kind"] == INPUT_VOLUME_KIND:
            unmatched = group.get("unmatched_batch_widths", [])
            if not isinstance(unmatched, list):
                raise ValueError("Declare unmatched_batch_widths as a list")

            validate_input_volume(selected, read, unmatched_batch_widths=unmatched)
            result.append(deepcopy(group))
            continue

        if group["kind"] == EXECUTION_POLICY_KIND:
            validate_execution_policy(selected, read)
            result.append(deepcopy(group))
            continue

        if group["kind"] == QUANTIZATION_KIND:
            validate_quantization(selected, read)
            result.append(deepcopy(group))
            continue

        if group["kind"] == CHUNK_SIZE_KIND:
            validate_chunk_sizes(selected, read)
            result.append(deepcopy(group))
            continue

        if group["kind"] in KINDS:
            validate_sensitivity(group["kind"], selected, read)
            result.append(deepcopy(group))
            continue

        families, controls, points = [], [], {}
        for condition in selected:
            manifest = read(condition["manifest"])

            if "workload_family" not in manifest:
                raise ValueError(
                    "Supporting comparisons require validated workload-family members"
                )

            families.append(manifest["workload_family"]["id"])
            config = deepcopy(read(condition["config"]))
            del config["execution"]["partition_policy"]

            if group["kind"] == "weak_scaling":
                del config["execution"]["gpu_workers"]
                del config["execution"]["partitions"]
                point = condition["gpu_workers"]
            else:
                point = condition["document_count"]

            controls.append(config)
            points.setdefault(point, []).append(condition)

        if len(set(families)) != 1 or any(config != controls[0] for config in controls):
            raise ValueError(
                "Comparison changes distribution family or fixed execution/inference controls"
            )

        if len(points) not in (2, 3):
            raise ValueError("Select two or three distinct comparison levels")

        for members in points.values():
            policies = Counter(condition["policy"] for condition in members)
            manifests = {condition["manifest_sha256"] for condition in members}

            if (
                policies != Counter({"equal_count": 1, "token_balanced": 1})
                or len(manifests) != 1
            ):
                raise ValueError(
                    "Each comparison level needs A/B on exactly the same input manifest"
                )

        if group["kind"] == "weak_scaling":
            if 1 not in points:
                raise ValueError(
                    "Weak scaling requires each policy own one-GPU baseline"
                )

            baseline = points[1][0]
            for condition in selected:
                workers = condition["gpu_workers"]

                if (
                    condition["document_count"] != baseline["document_count"] * workers
                    or condition["partitions"] != baseline["partitions"] * workers
                ):
                    raise ValueError(
                        "Weak scaling must preserve document demand and K per worker"
                    )

        result.append(deepcopy(group))

    return result


def _weak_scaling_series(members, successful, conditions, repetitions):
    series = []

    for policy in ("equal_count", "token_balanced"):
        values = []
        for repetition in range(1, repetitions + 1):
            matched = {
                conditions[row["condition_id"]]["gpu_workers"]: row
                for row in successful
                if row["policy"] == policy and row["repetition"] == repetition
            }

            if 1 not in matched:
                continue

            baseline = matched[1]
            base_condition = conditions[baseline["condition_id"]]
            for workers, row in sorted(matched.items()):
                condition = conditions[row["condition_id"]]
                values.append(
                    dict(
                        repetition=repetition,
                        gpu_workers=workers,
                        baseline_run=baseline["run_id"],
                        run_id=row["run_id"],
                        document_count=condition["document_count"],
                        source_tokens=condition["source_tokens"],
                        documents_per_worker=condition["document_count"] / workers,
                        source_tokens_per_worker=condition["source_tokens"] / workers,
                        partitions_per_worker=condition["partitions"] / workers,
                        time_ratio_to_one_gpu=row["complete_job_seconds"]
                        / baseline["complete_job_seconds"],
                        weak_time_efficiency=baseline["complete_job_seconds"]
                        / row["complete_job_seconds"],
                        source_tokens_per_gpu_ratio=(
                            condition["source_tokens"] / workers
                        )
                        / base_condition["source_tokens"],
                        generated_tokens=row["work"]["generated_tokens"],
                        rouge_l_f1=row["rouge_l_f1"],
                    )
                )

        by_gpu_count = {}
        for workers in sorted({condition["gpu_workers"] for condition in members}):
            efficiencies = [
                row["weak_time_efficiency"]
                for row in values
                if row["gpu_workers"] == workers
            ]
            by_gpu_count[str(workers)] = describe(efficiencies)

        series.append(
            dict(policy=policy, repetitions=values, by_gpu_count=by_gpu_count)
        )

    return series


def _workload_size_points(members, successful, conditions, repetitions):
    points = []

    for count in sorted({condition["document_count"] for condition in members}):
        contrasts = []
        for repetition in range(1, repetitions + 1):
            matched = {
                row["policy"]: row
                for row in successful
                if conditions[row["condition_id"]]["document_count"] == count
                and row["repetition"] == repetition
            }

            if len(matched) != 2:
                continue

            equal, balanced = matched["equal_count"], matched["token_balanced"]
            equal_phase = equal["driver_phases"].get("partition_assignment", {})
            balanced_phase = balanced["driver_phases"].get("partition_assignment", {})
            components = balanced_phase.get("components_seconds", {})
            phase_difference = None

            if "seconds" in equal_phase and "seconds" in balanced_phase:
                phase_difference = balanced_phase["seconds"] - equal_phase["seconds"]

            contrasts.append(
                dict(
                    repetition=repetition,
                    equal_count_run=equal["run_id"],
                    token_balanced_run=balanced["run_id"],
                    seconds_saved_including_overhead=equal["complete_job_seconds"]
                    - balanced["complete_job_seconds"],
                    assignment_phase_difference_seconds=phase_difference,
                    balanced_sort_seconds=components.get("sort_seconds"),
                    balanced_greedy_assignment_seconds=components.get(
                        "greedy_assignment_seconds"
                    ),
                    equal_count_generated_tokens=equal["work"]["generated_tokens"],
                    token_balanced_generated_tokens=balanced["work"][
                        "generated_tokens"
                    ],
                    rouge_l_f1_difference=balanced["rouge_l_f1"] - equal["rouge_l_f1"],
                )
            )

        source_tokens = next(
            c["source_tokens"] for c in members if c["document_count"] == count
        )
        savings = [row["seconds_saved_including_overhead"] for row in contrasts]
        points.append(
            dict(
                document_count=count,
                source_tokens=source_tokens,
                repetitions=contrasts,
                net_seconds_saved=describe(savings),
                positive_repetitions=sum(value > 0 for value in savings),
            )
        )

    return points


def supporting_reports(plan, rows):
    conditions = {condition["id"]: condition for condition in plan["conditions"]}
    weak, sizes = [], []

    for group in plan.get("comparisons", []):
        if group["kind"] not in {"weak_scaling", "workload_size"}:
            continue

        members = [conditions[identifier] for identifier in group["conditions"]]
        successful = [
            row
            for row in rows
            if row["condition_id"] in group["conditions"] and row["state"] == "success"
        ]
        complete = len(successful) == len(members) * plan["repetitions"]

        if group["kind"] == "weak_scaling":
            series = _weak_scaling_series(
                members, successful, conditions, plan["repetitions"]
            )
            weak.append(dict(id=group["id"], complete=complete, series=series))
        else:
            points = _workload_size_points(
                members, successful, conditions, plan["repetitions"]
            )
            sizes.append(
                dict(
                    id=group["id"],
                    complete=complete,
                    points=points,
                    interpretation="Net complete-job differences already include preparation/planning costs. Observations apply only to tested sizes; no universal break-even threshold is extrapolated.",
                )
            )

    return weak, sizes
