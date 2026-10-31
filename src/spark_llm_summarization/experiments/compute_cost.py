"""Calibration-only cost fitting and offline screening of a candidate placement."""

from collections import defaultdict
from copy import deepcopy
from dataclasses import asdict
import math
from pathlib import Path
import random
from types import SimpleNamespace

from spark_llm_summarization.artifacts import fingerprint, read_json
from spark_llm_summarization.data.workloads import (
    validate_workload_manifest,
    workload_statistics,
)
from spark_llm_summarization.experiments.calibration import (
    calibration_report,
    saved_software,
)
from spark_llm_summarization.measurement.traces import read_events, validate_call_traces
from spark_llm_summarization.partitioning import (
    assign_equal_count,
    assign_token_balanced,
    partition_token_totals,
)
from spark_llm_summarization.summarization.merge import build_merge_plan
from spark_llm_summarization.partitioning.cost_model import (
    inference_controls,
    predicted_seconds,
    source_work,
    validate_cost_model,
)
from spark_llm_summarization.partitioning.estimated_compute import (
    assign_estimated_compute,
)


def split_calibration(manifest, *, fit_documents, seed=42):
    """Freeze disjoint source subsets before collecting fit and validation runs."""
    rows = validate_workload_manifest(manifest)

    if manifest["profile"] != "calibration":
        raise ValueError("Split only a calibration manifest")

    if type(fit_documents) is not int or not 2 <= fit_documents <= len(rows) - 2:
        raise ValueError(
            "Reserve at least two documents for fitting and two for validation"
        )

    if type(seed) is not int or len({row["text_sha256"] for row in rows}) != len(rows):
        raise ValueError("Use an integer seed and distinct calibration source content")

    order = sorted(rows, key=lambda row: row["document_id"])
    random.Random(seed).shuffle(order)
    fit_ids = {row["document_id"] for row in order[:fit_documents]}
    result = {}

    for role in ("fit", "validation"):
        selected = [
            row for row in rows if (row["document_id"] in fit_ids) == (role == "fit")
        ]
        member = deepcopy(manifest)
        member["documents"] = deepcopy(selected)
        member["selection"]["calibration_document_count"] = len(selected)
        member["statistics"] = workload_statistics(selected)
        member["compute_cost_split"] = dict(
            role=role,
            seed=seed,
            parent_manifest_sha256=fingerprint(manifest),
        )
        validate_workload_manifest(member)
        result[role] = member

    return result


def _check_manifest(manifest, controls):
    validate_workload_manifest(manifest)
    tokenizer = manifest["metadata"]["tokenizer"]

    if (
        manifest["metadata"]["dataset"] != controls["dataset"]
        or tokenizer["name"] != controls["model"]["name"]
        or tokenizer["revision"] != controls["model"]["revision"]
    ):
        raise ValueError("Manifest dataset/tokenizer differs from the fitted controls")

    if any(
        controls["runtime"]["packages"].get(name) != version
        for name, version in tokenizer["packages"].items()
    ):
        raise ValueError("Manifest tokenizer packages differ from the fitted controls")


def _hardware_signature(directory, config):
    pool = read_json(directory / "worker-pool.json")

    if len(pool["allocation"]) != config["execution"]["gpu_workers"]:
        raise ValueError("Calibration hardware allocation is incomplete")

    hardware = set()

    for worker in pool["allocation"]:
        environment = worker["environment"]
        fields = [field.strip() for field in environment["nvidia_smi"].split(",")]

        if environment["errors"] or len(fields) != 4:
            raise ValueError("Calibration GPU environment evidence is invalid")

        name, _, driver, memory = fields
        hardware.add((name, driver, memory))

    if len(hardware) != 1:
        raise ValueError("Use comparable GPUs and driver versions for cost calibration")

    name, driver, memory = next(iter(hardware))

    return dict(gpu=name, driver=driver, memory_mib=memory)


def _load_examples(directories, *, role):
    """Load compatible examples with matching scientific controls and saved source."""
    audit = calibration_report(directories)

    if audit["rejected_runs"] or not audit["runs"]:
        raise ValueError(
            f"All {role} runs must pass raw-artifact calibration validation: {audit['rejected_runs']}"
        )

    examples, provenance = [], []
    signature = None
    identities = {}

    for run in audit["runs"]:
        directory = Path(run["directory"])
        config = read_json(directory / "resolved-config.json")
        manifest = read_json(directory / "input-manifest.json")

        if run["mode"] != "calibration" or manifest["profile"] != "calibration":
            raise ValueError(
                "Fit and held-out validation must use calibration runs, never evaluation results"
            )

        declared_role = manifest.get("compute_cost_split", {}).get("role")

        if declared_role is not None and declared_role != role:
            raise ValueError(
                f"Run belongs to the {declared_role} calibration split, not {role}"
            )

        if (
            config["batching"]["chunk_width"] != 1
            or config["batching"]["merge_width"] != 1
            or config["batching"]["formation_wait_ms"] != 0
            or config["execution"].get("scheduling_mode", "document_owned")
            != "document_owned"
        ):
            raise ValueError(
                "This screen requires scalar, document-owned calibration; batch time is not per-document work"
            )

        controls = inference_controls(config)
        _check_manifest(manifest, controls)
        plans = read_json(directory / "plans.json")
        session = read_json(directory / "raw/session.json")
        session["directory"] = str(directory / "raw")
        calls = validate_call_traces(
            read_events(session),
            plans,
            source_token_counts={
                row["document_id"]: row["source_token_count"]
                for row in manifest["documents"]
            },
            chunk_source_tokens=config["chunking"]["max_source_tokens"],
        )
        fan_ins = {plan["fan_in"] for plan in plans.values()}

        if len(fan_ins) != 1:
            raise ValueError("Calibration graphs use different merge fan-in")

        fan_in = next(iter(fan_ins))

        software = saved_software(directory)
        current = dict(
            controls=controls,
            software=software,
            merge_fan_in=fan_in,
            hardware=_hardware_signature(directory, config),
        )

        if signature is not None and current != signature:
            raise ValueError(
                "Calibration runs change inference controls, software or merge fan-in"
            )

        signature = current
        by_document = defaultdict(list)
        for call in calls.values():
            stats = call["statistics"]
            seconds = stats["generation_seconds"]

            if (
                stats["batch_width"] != 1
                or type(seconds) not in (int, float)
                or not math.isfinite(seconds)
                or seconds <= 0
            ):
                raise ValueError(
                    "Calibration needs finite positive scalar generation timers"
                )

            by_document[call["document_id"]].append(stats)

        for row in manifest["documents"]:
            identifier = row["document_id"]

            if identifier in identities and identities[identifier] != row:
                raise ValueError(
                    "Calibration source metadata changed between repetitions"
                )

            identities[identifier] = row
            size = controls["chunking"]["max_source_tokens"]
            chunks = (row["source_token_count"] + size - 1) // size
            canonical = build_merge_plan(
                identifier,
                chunks,
                fan_in=fan_in,
                max_summary_tokens=controls["generation"]["max_new_tokens"],
            )

            if fingerprint(asdict(canonical)) != fingerprint(plans[identifier]):
                raise ValueError(
                    "Saved graph differs from source-derived chunk/merge counts"
                )

            stages = defaultdict(list)
            for call in by_document[identifier]:
                stages[call["stage"]].append(call["generation_seconds"])

            examples.append(
                dict(
                    run_id=session["run_id"],
                    document_id=identifier,
                    text_sha256=row["text_sha256"],
                    source_tokens=row["source_token_count"],
                    chunk_calls=chunks,
                    merge_calls=len(canonical.nodes),
                    chunk_seconds=sum(stages["chunk"]),
                    merge_seconds=sum(stages["merge"]),
                )
            )

        provenance.append(
            dict(
                run_id=session["run_id"],
                manifest_sha256=run["manifest_sha256"],
                examples_sha256=fingerprint(examples[-len(manifest["documents"]) :]),
            )
        )

    if len({row["text_sha256"] for row in examples}) < 2:
        raise ValueError(
            "Use at least two distinct source documents per calibration split"
        )

    return dict(**signature, examples=examples, runs=provenance)


def fit_cost_model(directories):
    data = _load_examples(directories, role="fit")
    rows = data["examples"]
    chunks = sum(row["chunk_calls"] for row in rows)
    merges = sum(row["merge_calls"] for row in rows)

    if not merges:
        raise ValueError("Fit calibration must include observed merge calls")

    chunk_seconds = sum(row["chunk_seconds"] for row in rows)
    merge_seconds = sum(row["merge_seconds"] for row in rows)
    model = dict(
        format_version=1,
        kind="scalar_chunk_merge_cost",
        controls=data["controls"],
        software=data["software"],
        merge_fan_in=data["merge_fan_in"],
        training_runs=data["runs"],
        hardware=data["hardware"],
        training_examples=rows,
        coefficients=dict(
            chunk_seconds_per_call=chunk_seconds / chunks,
            merge_seconds_per_call=merge_seconds / merges,
            source_seconds_per_token=(chunk_seconds + merge_seconds)
            / sum(row["source_tokens"] for row in rows),
        ),
        target="sum_of_scalar_generate_timers_per_document",
    )
    model["model_sha256"] = fingerprint(model)

    return model


def _identity_overlap(left, right):
    return bool(
        {row["document_id"] for row in left} & {row["document_id"] for row in right}
    ) or bool(
        {row["text_sha256"] for row in left} & {row["text_sha256"] for row in right}
    )


def _partition_groups(assignments, count):
    groups = [[] for _ in range(count)]
    for row in assignments:
        groups[row.partition_id].append(row.document_id)

    return sorted(tuple(sorted(group)) for group in groups)


def _screen_placement(manifest, model, *, partition_count, seed):
    _check_manifest(manifest, model["controls"])
    documents = [
        SimpleNamespace(
            document_id=row["document_id"], token_count=row["source_token_count"]
        )
        for row in manifest["documents"]
    ]
    features = source_work(documents, model)
    predictions = {row["document_id"]: row["estimated_seconds"] for row in features}
    policies = dict(
        equal_count=assign_equal_count(
            documents, partition_count=partition_count, seed=seed
        ),
        token_balanced=assign_token_balanced(
            documents, partition_count=partition_count
        ),
        estimated_compute=assign_estimated_compute(
            documents, predictions, partition_count=partition_count
        ),
    )
    placements = {}

    for name, assignments in policies.items():
        loads = [0.0] * partition_count
        for assignment in assignments:
            loads[assignment.partition_id] += predictions[assignment.document_id]

        placements[name] = dict(
            assignments=[asdict(row) for row in assignments],
            predicted_partition_seconds=loads,
            source_tokens_per_partition=partition_token_totals(
                assignments, partition_count=partition_count
            ),
            predicted_max_to_mean=max(loads) / (sum(loads) / partition_count),
        )

    same_groups = _partition_groups(
        policies["token_balanced"], partition_count
    ) == _partition_groups(policies["estimated_compute"], partition_count)

    return dict(
        profile=manifest["profile"],
        manifest_sha256=fingerprint(manifest),
        features=features,
        placements=placements,
        same_groups_as_token_balanced=same_groups,
    )


def screen_cost_model(
    model, validation_directories, manifests, *, partition_count, seed=42
):
    """Evaluate a frozen model; validation outcomes never refit its coefficients."""
    validate_cost_model(model)

    if type(partition_count) is not int or partition_count < 1 or type(seed) is not int:
        raise ValueError("Use a positive partition count and integer placement seed")

    data = _load_examples(validation_directories, role="validation")

    if any(
        data[key] != model[key]
        for key in ("controls", "software", "merge_fan_in", "hardware")
    ):
        raise ValueError(
            "Held-out calibration changes fitted controls/software/hardware/graph budget"
        )

    if _identity_overlap(model["training_examples"], data["examples"]):
        raise ValueError("Fit and validation source content overlaps")

    residuals = []

    for row in data["examples"]:
        observed = row["chunk_seconds"] + row["merge_seconds"]
        residuals.append(
            dict(
                **row,
                observed_generation_seconds=observed,
                compute_predicted_seconds=predicted_seconds(row, model["coefficients"]),
                token_predicted_seconds=row["source_tokens"]
                * model["coefficients"]["source_seconds_per_token"],
            )
        )

    errors = {}

    for name in ("compute", "token"):
        absolute = [
            abs(row[f"{name}_predicted_seconds"] - row["observed_generation_seconds"])
            for row in residuals
        ]
        errors[name] = dict(
            mean_absolute_seconds=sum(absolute) / len(absolute),
            mean_absolute_relative_error=sum(
                error / row["observed_generation_seconds"]
                for error, row in zip(absolute, residuals)
            )
            / len(absolute),
        )

    targets = []

    for manifest in manifests:
        if manifest["profile"] == "calibration":
            raise ValueError(
                "Placement targets must be source-only evaluation manifests"
            )

        if _identity_overlap(
            manifest["documents"], model["training_examples"] + data["examples"]
        ):
            raise ValueError(
                "Placement target overlaps fit or validation calibration content"
            )

        targets.append(
            _screen_placement(
                manifest, model, partition_count=partition_count, seed=seed
            )
        )

    if not targets:
        raise ValueError("Supply at least one source-only placement target")

    return dict(
        format_version=1,
        kind="compute_cost_screen",
        model_sha256=model["model_sha256"],
        validation_runs=data["runs"],
        residuals=residuals,
        prediction_errors=errors,
        validation_observations=len(residuals),
        validation_unique_documents=len({row["text_sha256"] for row in residuals}),
        held_out_mae_improves=errors["compute"]["mean_absolute_seconds"]
        < errors["token"]["mean_absolute_seconds"],
        partition_count=partition_count,
        seed=seed,
        targets=targets,
        production_policy_enabled=False,
        interpretation=[
            "Coefficients and the source-token baseline use fitting calibration only. Held-out data do not refit them.",
            "Observed work is the sum of scalar generation timers, excluding queue waits, model loading and Spark overhead.",
            "Candidate placements use source lengths and predetermined graph counts only; no evaluation timing or text is consumed.",
            "Partition groups are compared independently of partition labels. Predicted loads are not Spark makespan or speedup evidence.",
            "Review held-out residuals and assignment differences before deciding whether policy C merits implementation and measured runs.",
            "Errors summarize recorded document-run observations; repeated documents are not independent held-out sources.",
        ],
    )
