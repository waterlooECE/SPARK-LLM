"""CPU batch-fill screening of frozen document-owned inputs, without inference."""

from collections import Counter
from pathlib import Path

from spark_llm_summarization.artifacts import file_sha256, read_json
from spark_llm_summarization.config import load_config
from spark_llm_summarization.data.identity import dataset_identity, tokenizer_identity
from spark_llm_summarization.data.tokenization import QwenTokenizer
from spark_llm_summarization.data.workload_manifest import validate_workload_manifest
from spark_llm_summarization.execution.spark import partition_memberships
from spark_llm_summarization.experiments.admission import production_schedule
from spark_llm_summarization.experiments.runner import load_campaign
from spark_llm_summarization.models import (
    MergePlan,
    PartitionAssignment,
    TokenizedDocument,
)
from spark_llm_summarization.summarization.merge import build_merge_plan
from spark_llm_summarization.summarization.prompting import formatter_from_config


def _occupancy(histogram: Counter, width: int) -> dict:
    batches = sum(histogram.values())
    chunks = sum(actual_width * count for actual_width, count in histogram.items())
    mean_width = chunks / batches if batches else 0

    return dict(
        chunk_calls=chunks,
        chunk_batches=batches,
        realized_chunk_widths=dict(sorted(histogram.items())),
        mean_chunk_width=mean_width,
        full_chunk_batch_fraction=histogram[width] / batches if batches else 0,
        occupied_row_fraction=mean_width / width,
    )


def summarize_supply(
    partitions: dict[int, list[MergePlan]], *, widths: list[int], admission: int | None
) -> list[dict]:
    """Count realized widths using production dispatch, preserving partition boundaries."""
    if (
        not widths
        or any(type(width) is not int or width < 1 for width in widths)
        or widths != sorted(set(widths))
    ):
        raise ValueError(
            "Widths must be distinct positive integers in increasing order"
        )

    if admission is not None and (type(admission) is not int or admission < 1):
        raise ValueError("Admission must be a positive integer")

    summaries = []
    for width in widths:
        histogram, merge_calls = Counter(), 0
        partition_summaries = []
        for partition_id, plans in partitions.items():
            calls = production_schedule(plans, width=width, admission=admission)
            chunk_widths = Counter(
                len(call["nodes"]) for call in calls if call["stage"] == "chunk"
            )
            merges = sum(call["stage"] == "merge" for call in calls)
            partition_summaries.append(
                dict(
                    partition_id=partition_id,
                    documents=len(plans),
                    merge_calls=merges,
                    **_occupancy(chunk_widths, width),
                )
            )
            histogram.update(chunk_widths)
            merge_calls += merges

        summaries.append(
            dict(
                width=width,
                merge_calls=merge_calls,
                **_occupancy(histogram, width),
                partitions=partition_summaries,
            )
        )

    return summaries


def prepared_batch_supply(
    campaign: Path, *, condition_id: str, widths: list[int], cache_dir: Path
) -> dict:
    """Screen a frozen condition using saved token counts and the local pinned tokenizer.

    Campaign hashes, manifest metadata and assignment coverage are checked. Source
    text is not retokenized; use the separate workload verification for that check.
    """
    campaign = campaign.resolve()
    plan = load_campaign(campaign)
    condition = next(
        (item for item in plan["conditions"] if item["id"] == condition_id), None
    )
    if condition is None:
        raise ValueError(f"Unknown frozen condition: {condition_id}")

    config = load_config(campaign / condition["config"])
    if config["execution"]["scheduling_mode"] != "document_owned":
        raise ValueError("Batch supply screening requires document-owned execution")

    manifest = read_json(campaign / condition["manifest"])
    rows = validate_workload_manifest(manifest)
    metadata = manifest["metadata"]
    if (
        metadata["tokenizer"] != tokenizer_identity(config)
        or metadata["dataset"] != dataset_identity(config)
    ):
        raise ValueError(
            "Manifest dataset/tokenizer identity differs from configuration"
        )

    tokenizer = QwenTokenizer(
        model_name=config["model"]["name"],
        revision=config["model"]["revision"],
        cache_dir=str(cache_dir),
    )
    formatter = formatter_from_config(config, tokenizer=tokenizer.backend)
    documents = [
        TokenizedDocument(row["document_id"], (0,) * row["source_token_count"])
        for row in rows
    ]
    assignments = [
        PartitionAssignment(**assignment)
        for assignment in read_json(campaign / condition["assignments"])["assignments"]
    ]
    memberships = partition_memberships(
        documents, assignments, partition_count=config["execution"]["partitions"]
    )
    chunk_limit = config["chunking"]["max_source_tokens"]
    plans = {
        document.document_id: build_merge_plan(
            document.document_id,
            (document.token_count + chunk_limit - 1) // chunk_limit,
            fan_in=formatter.merge_fan_in,
            max_summary_tokens=config["generation"]["max_new_tokens"],
        )
        for document in documents
    }
    partitions = {
        partition_id: [plans[identifier] for identifier in identifiers]
        for partition_id, identifiers in memberships.items()
    }
    admission = config["batching"].get("max_inflight_documents")

    return dict(
        kind="cpu_batch_supply_screen",
        campaign_id=plan["campaign_id"],
        condition_id=condition_id,
        input_hashes={
            name: file_sha256(campaign / name)
            for name in (
                "plan.json",
                condition["config"],
                condition["manifest"],
                condition["assignments"],
            )
        },
        model=config["model"],
        documents=len(documents),
        source_tokens=sum(document.token_count for document in documents),
        source_chunk_limit=chunk_limit,
        admission=admission,
        merge_fan_in=formatter.merge_fan_in,
        interpretation=(
            "Production FIFO dispatch from saved source counts and merge graphs. "
            "Realized widths describe request supply, not GPU capacity or speedup. "
            "No inference, padding, timing or quality measurements."
        ),
        widths=summarize_supply(partitions, widths=widths, admission=admission),
    )
