"""Measure CPU preparation and serialized document payloads without execution."""

from copy import deepcopy
from importlib import metadata
import resource
import sys
import time

from pyspark.serializers import CloudPickleSerializer

from spark_llm_summarization.artifacts import fingerprint
from spark_llm_summarization.config import validate_config
from spark_llm_summarization.data.workload_manifest import (
    text_hash,
    validate_workload_manifest,
)
from spark_llm_summarization.execution.pipeline import prepare_workload
from spark_llm_summarization.partitioning.planning import plan_assignments
from spark_llm_summarization.summarization.merge import build_merge_plan


def peak_rss_bytes() -> int:
    """Return the process lifetime RSS high-water mark in bytes on Linux/macOS."""
    maximum = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss

    if sys.platform == "darwin":
        return int(maximum)

    if sys.platform.startswith("linux"):
        return int(maximum * 1024)

    raise ValueError("Peak RSS normalization supports Linux and macOS only")


def _validate_prepared_inputs(config, records, documents, tokenized, plans):
    expected_ids = [record["document_id"] for record in records]

    if [document.document_id for document in documents] != expected_ids:
        raise ValueError(
            "Prepared source documents differ from manifest order/coverage"
        )

    if [document.document_id for document in tokenized] != expected_ids:
        raise ValueError(
            "Prepared tokenized documents differ from manifest order/coverage"
        )

    if set(plans) != set(expected_ids):
        raise ValueError("Prepared merge plans differ from manifest coverage")

    source_limit = config["chunking"]["max_source_tokens"]
    output_limit = config["generation"]["max_new_tokens"]

    for record, source, document in zip(records, documents, tokenized, strict=True):
        if (
            source.source != record["source"]
            or text_hash(source.text) != record["text_sha256"]
            or text_hash(source.reference_summary) != record["reference_sha256"]
            or document.token_count != record["source_token_count"]
        ):
            raise ValueError(f"Prepared content differs for {record['document_id']}")

        chunk_count = (document.token_count + source_limit - 1) // source_limit
        plan = plans[document.document_id]
        canonical = build_merge_plan(
            document.document_id,
            chunk_count,
            fan_in=plan.fan_in,
            max_summary_tokens=output_limit,
        )

        if plan != canonical:
            raise ValueError(
                f"Prepared merge topology differs for {document.document_id}"
            )


def _graph_coverage(config, tokenized, plans):
    maximum_levels = maximum_children = 0

    for plan in plans.values():
        levels = {f"chunk:{index}": 0 for index in range(plan.chunk_count)}

        for node in plan.nodes:
            levels[node.node_id] = 1 + max(
                levels[predecessor] for predecessor in node.predecessor_ids
            )
            maximum_children = max(maximum_children, len(node.predecessor_ids))

        maximum_levels = max(maximum_levels, levels[plan.final_node_id])

    largest_document = max(tokenized, key=lambda document: document.token_count)

    return {
        "largest_document_id": largest_document.document_id,
        "largest_document_source_tokens": largest_document.token_count,
        "maximum_source_chunk_tokens": min(
            config["chunking"]["max_source_tokens"], largest_document.token_count
        ),
        "maximum_source_chunks_per_document": max(
            plan.chunk_count for plan in plans.values()
        ),
        "logical_chunk_calls": sum(plan.chunk_count for plan in plans.values()),
        "logical_merge_calls": sum(len(plan.nodes) for plan in plans.values()),
        "maximum_merge_levels": maximum_levels,
        "maximum_merge_children": maximum_children,
        "maximum_merge_child_content_tokens_bound": (
            maximum_children * config["generation"]["max_new_tokens"]
        ),
        "configured_merge_source_tokens_limit": config["merge"]["max_source_tokens"],
        "merge_content_bound_excludes_separator_and_prompt_tokens": True,
    }


def _placement_payloads(config, manifest, tokenized, plans, counts, serializer):
    by_id = {document.document_id: document for document in tokenized}
    measurements = []

    for count in counts:
        for policy in ("equal_count", "token_balanced"):
            placement_config = deepcopy(config)
            placement_config["execution"].update(
                partitions=count, partition_policy=policy
            )
            timings = {}
            started = time.perf_counter()
            assignments, artifact = plan_assignments(
                tokenized,
                placement_config,
                timings=timings,
                manifest=manifest,
                plans=plans,
            )
            placement_seconds = time.perf_counter() - started
            pairs = [
                (assignment.partition_id, by_id[assignment.document_id])
                for assignment in assignments
            ]

            started = time.perf_counter()
            keyed_payload_bytes = len(serializer.dumps(pairs))
            partitions = []

            for partition_id in range(count):
                members = [pair for pair in pairs if pair[0] == partition_id]
                partitions.append(
                    {
                        "partition_id": partition_id,
                        "document_count": len(members),
                        "source_token_count": sum(
                            document.token_count for _, document in members
                        ),
                        "serialized_keyed_payload_bytes": len(
                            serializer.dumps(members)
                        ),
                    }
                )

            measurements.append(
                {
                    "partition_count": count,
                    "partition_policy": policy,
                    "assignment_sha256": fingerprint(artifact),
                    "placement_seconds": placement_seconds,
                    "placement_components_seconds": timings,
                    "serialization_seconds": time.perf_counter() - started,
                    "serialized_keyed_payload_bytes": keyed_payload_bytes,
                    "partitions": partitions,
                }
            )

    return measurements


def preflight_preparation(
    config: dict, manifest: dict, *, partition_counts=(3, 12, 48)
) -> dict:
    """Verify and prepare one workload, measuring CPU resources and payload sizes.

    Run in a fresh process for a workload-specific RSS high-water mark. This
    invokes the real tokenizer/preparation path, but no model, Spark context or
    inference. Serialized sizes exclude Spark framing, closures and wire traffic.
    """
    validate_config(config)
    records = validate_workload_manifest(manifest)
    counts = tuple(partition_counts)

    if (
        not counts
        or any(type(count) is not int or count < 1 for count in counts)
        or len(set(counts)) != len(counts)
    ):
        raise ValueError("Partition counts must be distinct positive integers")

    if config["execution"]["scheduling_mode"] != "document_owned":
        raise ValueError(
            "Preparation payload preflight requires document_owned execution"
        )

    started = time.perf_counter()
    rss_before = peak_rss_bytes()
    components = {}
    preparation_started = time.perf_counter()
    documents, tokenized, plans = prepare_workload(config, manifest, timings=components)
    preparation_seconds = time.perf_counter() - preparation_started
    rss_after_preparation = peak_rss_bytes()
    _validate_prepared_inputs(config, records, documents, tokenized, plans)

    serializer = CloudPickleSerializer()
    serialization_started = time.perf_counter()
    tokenized_bytes = len(serializer.dumps(tokenized))
    plans_bytes = len(serializer.dumps(plans))
    serialization_seconds = time.perf_counter() - serialization_started
    placements = _placement_payloads(
        config, manifest, tokenized, plans, counts, serializer
    )

    return {
        "format_version": 1,
        "purpose": "cpu_preparation_preflight",
        "config_sha256": fingerprint(config),
        "manifest_sha256": fingerprint(manifest),
        "document_count": len(tokenized),
        "total_source_tokens": sum(document.token_count for document in tokenized),
        "source_counts": manifest["statistics"]["source_counts"],
        "source_content_and_reference_hashes_verified": True,
        "preparation_seconds": preparation_seconds,
        "preparation_components_seconds": components,
        "total_preflight_seconds": time.perf_counter() - started,
        "memory": {
            "platform": sys.platform,
            "process_peak_rss_before_preparation_bytes": rss_before,
            "process_peak_rss_after_preparation_bytes": rss_after_preparation,
            "process_peak_rss_after_serialization_bytes": peak_rss_bytes(),
            "scope": "Process lifetime high-water mark, including tokenizer and serialization",
        },
        "execution": {
            "tokenizer_loaded": True,
            "model_weights_loaded": False,
            "spark_context_created": False,
            "inference_executed": False,
        },
        "request_graph": _graph_coverage(config, tokenized, plans),
        "serialization": {
            "serializer": "pyspark.serializers.CloudPickleSerializer",
            "pyspark_version": metadata.version("pyspark"),
            "serialized_tokenized_documents_bytes": tokenized_bytes,
            "serialized_merge_plans_bytes": plans_bytes,
            "serialization_seconds": serialization_seconds,
            "scope": "Serialized object sizes; excludes Spark framing, closures and wire traffic",
            "placements": placements,
        },
    }
