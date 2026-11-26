"""Declare output-preservation partners from complete frozen experiment designs."""

from collections import defaultdict
from collections.abc import Callable
from itertools import combinations

from spark_llm_summarization.experiments.admission_window import (
    HISTORICAL_KIND,
    HISTORICAL_POLICY,
    KINDS as DOCUMENT_SCHEDULE_KINDS,
    document_schedule_pairs,
    historical_streaming_reference,
)
from spark_llm_summarization.experiments.chunk_sizes import input_volume_requirements
from spark_llm_summarization.experiments.comparisons import validate_comparisons
from spark_llm_summarization.experiments.execution_policy import MODES
from spark_llm_summarization.experiments.sensitivity import (
    partition_count_requirements,
    treatment_level,
)
from spark_llm_summarization.measurement.summary_validation import _matching_controls


_POLICIES = ("equal_count", "token_balanced", "estimated_compute")
_SUPPORTED_KINDS = {
    "batching_interaction",
    "partition_count",
    "execution_policy",
    "workload_size",
    "weak_scaling",
    "input_volume",
} | DOCUMENT_SCHEDULE_KINDS


def _programme_comparisons(plan, read):
    """Validate each experiment's own partners, then reference shared pairs once."""
    programme = read(plan["run_programme"]["path"])
    declared_conditions = {
        condition for experiment in programme["experiments"]
        for condition in experiment["conditions"]
    }
    if declared_conditions != {condition["id"] for condition in plan["conditions"]}:
        raise ValueError("Shared experiments must cover exactly the scheduled conditions")

    pairs = {}
    for experiment in programme["experiments"]:
        identifiers = set(experiment["conditions"])
        scope = dict(plan)
        scope.pop("run_programme")
        scope["conditions"] = [
            condition
            for condition in plan["conditions"]
            if condition["id"] in identifiers
        ]
        scope["order"] = [
            run for run in plan["order"] if run["condition_id"] in identifiers
        ]
        scope["comparisons"] = [
            group
            for group in plan["comparisons"]
            if group["id"] in experiment["comparisons"]
        ]
        declared = required_comparisons(scope, read)
        for pair in declared["comparisons"]:
            pairs.setdefault(frozenset(pair), pair)

    return dict(
        format_version=1,
        name="shared-experiment-output-comparisons",
        campaign_id=plan["campaign_id"],
        policy="identical_summary_text",
        comparisons=list(pairs.values()),
    )


def required_comparisons(plan: dict, read: Callable[[str], dict]) -> dict:
    """Name all planned same-workload partners without consulting run results.

    Policy and own-policy strong-scaling pairs use frozen matching keys. Declared
    sensitivity, execution and input-shape comparisons reuse their existing
    validators/helpers. Different workload sizes cannot be paired for identical
    per-document text; their same-manifest A/B comparisons remain required.
    """
    if "run_programme" in plan:
        return _programme_comparisons(plan, read)

    conditions = {condition["id"]: condition for condition in plan["conditions"]}
    order = {run["run_id"]: run for run in plan["order"]}
    repetitions = plan["repetitions"]

    if type(repetitions) is not int or repetitions < 1:
        raise ValueError("Declare a positive frozen repetition count")

    if (
        not conditions
        or len(conditions) != len(plan["conditions"])
        or not order
        or len(order) != len(plan["order"])
    ):
        raise ValueError("Frozen conditions and run IDs must be nonempty and unique")

    configs, indexed_runs = {}, {}
    for run in order.values():
        cell = run["condition_id"], run["repetition"]

        if cell in indexed_runs:
            raise ValueError("Duplicate frozen condition/repetition")

        indexed_runs[cell] = run["run_id"]

    expected = {
        (identifier, repetition)
        for identifier in conditions
        for repetition in range(1, repetitions + 1)
    }
    if set(indexed_runs) != expected:
        raise ValueError("Frozen order must contain every planned condition/repetition")

    saved = {}

    def read_saved(name):
        if name not in saved:
            saved[name] = read(name)

        return saved[name]

    policy_groups, scaling_groups = defaultdict(list), defaultdict(list)
    for condition in conditions.values():
        config = read_saved(condition["config"])
        configs[condition["id"]] = config

        if any(
            config["execution"][field] != condition[metadata]
            for field, metadata in (
                ("partition_policy", "policy"),
                ("gpu_workers", "gpu_workers"),
                ("partitions", "partitions"),
            )
        ):
            raise ValueError(
                "Condition metadata differs from frozen execution controls"
            )

        if condition["policy"] not in _POLICIES:
            raise ValueError("Unsupported output-comparison partition policy")

        policy_groups[condition["pair_key"]].append(condition)
        scaling_groups[condition["scaling_key"]].append(condition)

    groups = plan.get("comparisons", [])
    if any(group["kind"] not in _SUPPORTED_KINDS for group in groups):
        raise ValueError("Unsupported required-output comparison kind")

    validate_comparisons(groups, list(conditions.values()), read_saved)
    if any(group["kind"] == HISTORICAL_KIND for group in groups):
        baseline = historical_streaming_reference(plan, read_saved)["reference_output"]
        return dict(
            format_version=1,
            name="historical-streaming-output-comparisons",
            campaign_id=plan["campaign_id"],
            policy=HISTORICAL_POLICY,
            comparisons=[[baseline["run_id"], run_id] for run_id in order],
        )

    condition_pairs = []

    for _, members in sorted(policy_groups.items()):
        policies = [member["policy"] for member in members]

        if len(policies) != len(set(policies)):
            raise ValueError("Duplicate policy in a frozen matched group")

        members = sorted(members, key=lambda member: _POLICIES.index(member["policy"]))
        condition_pairs.extend(
            (left["id"], right["id"]) for left, right in combinations(members, 2)
        )

    for _, members in sorted(scaling_groups.items()):
        if len(members) < 2:
            continue

        by_workers = {member["gpu_workers"]: member for member in members}
        if (
            len(by_workers) != len(members)
            or 1 not in by_workers
            or len({member["policy"] for member in members}) != 1
        ):
            raise ValueError(
                "Strong scaling needs one own-policy baseline per GPU count"
            )

        condition_pairs.extend(
            (by_workers[1]["id"], member["id"])
            for workers, member in sorted(by_workers.items())
            if workers != 1
        )

    for group in groups:
        selected = [conditions[identifier] for identifier in group["conditions"]]

        if group["kind"] in DOCUMENT_SCHEDULE_KINDS:
            condition_pairs.extend(
                document_schedule_pairs(group["kind"], selected, read_saved)
            )

        if group["kind"] == "batching_interaction":
            cells = {
                (
                    condition["policy"],
                    treatment_level(group["kind"], configs[condition["id"]]),
                ): condition["id"]
                for condition in selected
            }
            levels = sorted({level for _, level in cells})
            condition_pairs.extend(
                (cells[policy, levels[0]], cells[policy, levels[1]])
                for policy in ("equal_count", "token_balanced")
            )

        if group["kind"] == "execution_policy":
            modes = {
                configs[condition["id"]]["execution"].get(
                    "scheduling_mode", "document_owned"
                ): condition["id"]
                for condition in selected
            }
            condition_pairs.append((modes[MODES[0]], modes[MODES[1]]))

    candidates = [
        [indexed_runs[left, repetition], indexed_runs[right, repetition]]
        for left, right in condition_pairs
        for repetition in range(1, repetitions + 1)
    ]
    for kind, generator in (
        ("partition_count", partition_count_requirements),
        ("input_volume", input_volume_requirements),
    ):
        if any(group["kind"] == kind for group in groups):
            candidates.extend(generator(plan, read_saved)["comparisons"])

    pairs = {}
    for left, right in candidates:
        if left not in order or right not in order or left == right:
            raise ValueError("Required partner is missing from the frozen run order")

        baseline, candidate = order[left], order[right]
        if baseline["repetition"] != candidate["repetition"]:
            raise ValueError("Required output partners must use the same repetition")

        source, target = (
            conditions[run["condition_id"]] for run in (baseline, candidate)
        )
        if source["manifest_sha256"] != target["manifest_sha256"]:
            raise ValueError("Output partners must share the frozen source workload")

        _matching_controls(baseline, candidate, plan, read_saved)
        pairs.setdefault(frozenset((left, right)), [left, right])

    covered = {
        order[identifier]["condition_id"]
        for pair in pairs.values()
        for identifier in pair
    }
    if covered != set(conditions):
        raise ValueError("Every frozen condition needs a declared output partner")

    return dict(
        format_version=1,
        name="planned-output-comparisons",
        campaign_id=plan["campaign_id"],
        policy="identical_summary_text",
        comparisons=list(pairs.values()),
    )
