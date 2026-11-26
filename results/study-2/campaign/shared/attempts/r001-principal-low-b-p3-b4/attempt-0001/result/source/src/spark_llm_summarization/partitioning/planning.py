"""Create or replay deterministic document-to-partition assignments."""

from dataclasses import asdict
import time

from spark_llm_summarization.artifacts import fingerprint
from spark_llm_summarization.models import PartitionAssignment
from spark_llm_summarization.partitioning.cost_model import (
    source_work,
    validate_policy_evidence,
)
from spark_llm_summarization.partitioning.estimated_compute import (
    assign_estimated_compute,
)
from spark_llm_summarization.partitioning import (
    assign_equal_count,
    assign_token_balanced,
    validate_assignments,
)


def plan_assignments(
    documents,
    config,
    *,
    saved=None,
    timings=None,
    manifest=None,
    plans=None,
    purpose="development_correctness",
):
    count, policy = (
        config["execution"]["partitions"],
        config["execution"]["partition_policy"],
    )
    seed = config["execution"]["seed"]
    costs = None

    if policy == "estimated_compute":
        if manifest is None:
            raise ValueError("Policy C requires source provenance for leakage checks")

        started = time.monotonic_ns()
        model = validate_policy_evidence(
            config, manifest, require_screened_target=purpose == "benchmark"
        )

        if {d.document_id: d.token_count for d in documents} != {
            row["document_id"]: row["source_token_count"]
            for row in manifest["documents"]
        }:
            raise ValueError("Policy C documents differ from their source manifest")

        validated_at = time.monotonic_ns()
        costs = source_work(documents, model, plans=plans)
        predictions = {row["document_id"]: row["estimated_seconds"] for row in costs}

        if timings is not None:
            timings.update(
                cost_model_validation_seconds=(validated_at - started) / 1e9,
                cost_estimation_seconds=(time.monotonic_ns() - validated_at) / 1e9,
            )

    if saved is not None:
        if (
            saved.get("format_version"),
            saved.get("partition_count"),
            saved.get("policy"),
            saved.get("seed"),
        ) != (1, count, policy, seed):
            raise ValueError("Saved assignments differ from partitioning controls")

        assignments = tuple(PartitionAssignment(**row) for row in saved["assignments"])

        if (
            costs is not None
            and saved.get("cost_model_sha256") != model["model_sha256"]
        ):
            raise ValueError("Saved assignments used a different cost model")
    elif policy == "equal_count":
        assignments = assign_equal_count(documents, partition_count=count, seed=seed)
    elif policy == "token_balanced":
        assignments = assign_token_balanced(
            documents, partition_count=count, timings=timings
        )
    elif policy == "estimated_compute":
        assignments = assign_estimated_compute(
            documents, predictions, partition_count=count, timings=timings
        )
    else:
        raise ValueError(f"Unsupported placement policy: {policy}")

    validate_assignments(documents, assignments, partition_count=count)
    artifact = {
        "format_version": 1,
        "partition_count": count,
        "policy": policy,
        "seed": seed,
        "assignments": [asdict(row) for row in assignments],
    }

    if costs is not None:
        totals = [0.0] * count
        for assignment in assignments:
            totals[assignment.partition_id] += predictions[assignment.document_id]

        artifact.update(
            cost_model_sha256=model["model_sha256"],
            cost_screen_sha256=fingerprint(config["compute_cost"]["screen"]),
            estimated_work=costs,
            predicted_partition_seconds=totals,
        )

    return assignments, artifact
