"""Halve planned workloads while checking their source-distribution controls."""

from bisect import bisect_right
from collections import Counter
from copy import deepcopy
from itertools import combinations
import json
import random
import statistics

from spark_llm_summarization.artifacts import digest
from spark_llm_summarization.data.workload_manifest import (
    family_hash,
    quantiles,
    validate_records,
    validate_workload_manifest,
    workload_statistics,
)
from spark_llm_summarization.summarization.merge import build_merge_plan


PROFILE_SEED = 845501
WEAK_SEED = 856501
NATURAL_SEED = 852501
NATURAL_ORDER_SEED = 852601
CV_TARGETS = dict(low=0.10, moderate=0.50, high=1.00)
WEAK_BOUNDS = dict(
    tokens_relative=0.01,
    chunks_relative=0.02,
    merges_relative=0.01,
    pairwise_cdf_absolute=0.05,
)


def paired_half(records: list[dict], *, seed: int, label: str) -> list[dict]:
    """Choose one unchanged report from each adjacent length pair within a source."""
    validate_records(records, positive_tokens=True)
    selected = []
    for source in sorted({row["source"] for row in records}):
        members = sorted(
            (row for row in records if row["source"] == source),
            key=lambda row: (row["source_token_count"], row["document_id"]),
        )
        if len(members) % 2:
            raise ValueError("Paired halving requires even document counts per source")

        generator = random.Random(f"{seed}:{label}:{source}")
        for position in range(0, len(members), 2):
            selected.append(deepcopy(members[position + generator.randrange(2)]))

    random.Random(f"{seed}:{label}:order").shuffle(selected)
    return selected


def _manifest(parent, rows, parent_hash, seed, method):
    manifest = deepcopy(parent)
    manifest.pop("workload_family", None)
    selection = manifest["selection"]
    selection.pop("source_pool_verification", None)
    selection.update(seed=seed, evaluation_document_count=len(rows))
    if parent["profile"] != "natural":
        selection.update(
            method=method,
            source_quotas=dict(sorted(Counter(row["source"] for row in rows).items())),
        )
        if "target_total_source_tokens" in selection:
            selection["target_total_source_tokens"] = round(
                selection["target_mean_source_tokens"] * len(rows)
            )

    manifest.update(
        documents=deepcopy(rows),
        statistics=workload_statistics(rows),
        reduction=dict(
            method=method,
            parent_manifest_sha256=parent_hash,
            parent_document_count=len(parent["documents"]),
            sampling_population="parent_manifest",
        ),
    )
    validate_workload_manifest(manifest)
    return manifest


def _source_demand(rows):
    chunks = [(row["source_token_count"] + 2047) // 2048 for row in rows]
    return dict(
        tokens=sum(row["source_token_count"] for row in rows),
        chunks=sum(chunks),
        merges=sum(
            len(build_merge_plan(row["document_id"], count, fan_in=124).nodes)
            for row, count in zip(rows, chunks)
        ),
    )


def _cdf_distance(first, second):
    left = sorted(row["source_token_count"] for row in first)
    right = sorted(row["source_token_count"] for row in second)
    return max(
        abs(
            bisect_right(left, value) / len(left)
            - bisect_right(right, value) / len(right)
        )
        for value in set(left + right)
    )


def check_weak_blocks(blocks: list[list[dict]], reference: dict) -> dict:
    """Apply the existing per-GPU token, call-count and length-CDF bounds."""
    demands = [_source_demand(rows) for rows in blocks]
    errors = {
        name: max(
            abs(row[name] / statistics.mean(item[name] for item in demands) - 1)
            for row in demands
        )
        for name in ("tokens", "chunks", "merges")
    }
    distance = max(
        _cdf_distance(left, right) for left, right in combinations(blocks, 2)
    )
    count = len(reference["documents"])
    quotas = reference["statistics"]["source_counts"]
    sources = [
        dict(sorted(Counter(row["source"] for row in rows).items())) for rows in blocks
    ]
    unique = len({row["text_sha256"] for rows in blocks for row in rows})
    accepted = (
        all(len(rows) == count for rows in blocks)
        and unique == len(blocks) * count
        and sources == [quotas] * len(blocks)
        and distance <= WEAK_BOUNDS["pairwise_cdf_absolute"]
        and all(errors[name] <= WEAK_BOUNDS[name + "_relative"] for name in errors)
    )
    return dict(
        accepted=accepted,
        demands=demands,
        relative_errors=errors,
        maximum_pairwise_cdf_distance=distance,
        source_counts=sources,
        unique_sources=unique,
    )


def _weak_members(parent, reference, parent_hash):
    old_count = reference["reduction"]["parent_document_count"]
    if len(parent["documents"]) != 3 * old_count:
        raise ValueError("Weak-scaling parent must contain three full original blocks")

    blocks = [reference["documents"]]
    for number in (2, 3):
        original = parent["documents"][(number - 1) * old_count : number * old_count]
        blocks.append(paired_half(original, seed=WEAK_SEED, label=f"weak-{number}"))

    checks = check_weak_blocks(blocks, reference)
    if not checks["accepted"]:
        raise ValueError(f"Halved weak-scaling blocks fail unchanged bounds: {checks}")

    count = len(reference["documents"])
    members = {
        count * level: [row for block in blocks[:level] for row in block]
        for level in (1, 2, 3)
    }
    definition = deepcopy(parent["workload_family"]["definition"])
    definition.update(
        selection_method="source_stratified_length_pair_halving",
        sizes=list(members),
        seed=WEAK_SEED,
        reference_sha256=family_hash(reference),
        target_statistics=reference["statistics"],
        target_quantiles=quantiles(reference["documents"]),
        parent_family_id=parent["workload_family"]["id"],
        parent_manifest_sha256=parent_hash,
        weak_scaling_block_tolerances=WEAK_BOUNDS,
        member_sha256={str(size): family_hash(rows) for size, rows in members.items()},
    )
    identifier = family_hash(definition)
    manifests = {}
    for size, rows in members.items():
        manifest = _manifest(
            parent, rows, parent_hash, WEAK_SEED, "half_each_parent_block"
        )
        manifest["workload_family"] = dict(
            id=identifier, definition=deepcopy(definition)
        )
        manifest["reduction"].update(
            parent_block_document_count=old_count,
            selected_block_document_count=count,
            selected_prefix_blocks=size // count,
        )
        validate_workload_manifest(manifest)
        manifests[f"weak-{size}.json"] = manifest

    return manifests, checks


def build_reduced_workloads(parent_bytes: dict[str, bytes]) -> tuple[dict, dict]:
    """Build checked half-size inputs without editing parents or reading run timings."""
    if set(parent_bytes) != {"low", "moderate", "high", "natural", "weak"}:
        raise ValueError("Supply low/moderate/high, natural and weak parent manifests")

    parents = {name: json.loads(content) for name, content in parent_bytes.items()}
    hashes = {name: digest(content) for name, content in parent_bytes.items()}
    for name, parent in parents.items():
        validate_workload_manifest(parent)
        if parent["profile"] != ("high" if name == "weak" else name):
            raise ValueError(f"Wrong parent workload profile: {name}")

        forbidden = set(parent["selection"]["calibration_text_hashes"])
        forbidden.update(parent["selection"]["previous_benchmark_text_hashes"])
        identities = [row["text_sha256"] for row in parent["documents"]]
        if len(set(identities)) != len(identities) or forbidden.intersection(
            identities
        ):
            raise ValueError(
                f"Parent duplicates sources or overlaps exclusions: {name}"
            )

    high = parents["high"]
    original_count = len(high["documents"])
    if any(
        len(parents[name]["documents"]) != original_count
        for name in (*CV_TARGETS, "natural")
    ):
        raise ValueError(
            "Profile and natural parents must have the same document count"
        )

    if parents["weak"]["documents"][:original_count] != high["documents"]:
        raise ValueError("Weak parent must retain the high-profile first block")

    if (
        parents["weak"]["workload_family"]["definition"].get(
            "weak_scaling_block_tolerances"
        )
        != WEAK_BOUNDS
    ):
        raise ValueError("Weak parent changes the required block-matching bounds")

    if any(
        parent["metadata"] != high["metadata"]
        or parent["corpus_index_sha256"] != high["corpus_index_sha256"]
        for parent in parents.values()
    ):
        raise ValueError("Parent corpus and tokenizer provenance differs")

    manifests, profile_checks = {}, {}
    used = set()
    for name, target in CV_TARGETS.items():
        parent = parents[name]
        rows = paired_half(parent["documents"], seed=PROFILE_SEED, label=name)
        manifest = _manifest(
            parent,
            rows,
            hashes[name],
            PROFILE_SEED,
            "source_stratified_length_pair_halving",
        )
        stats = manifest["statistics"]
        cv_error = abs(stats["length_cv"] - target)
        token_error = abs(
            stats["total_source_tokens"]
            / (parent["statistics"]["total_source_tokens"] / 2)
            - 1
        )
        identities = {row["text_sha256"] for row in rows}
        if cv_error > 0.05 or token_error > 0.01 or used.intersection(identities):
            raise ValueError(f"Halved profile fails unchanged matching bounds: {name}")

        used.update(identities)
        manifests[f"{name}-{len(rows)}.json"] = manifest
        profile_checks[name] = dict(
            cv_absolute_error=cv_error, tokens_relative_error=token_error
        )

    profile_rows = list(manifests.values())
    quotas = [manifest["statistics"]["source_counts"] for manifest in profile_rows]
    totals = [
        manifest["statistics"]["total_source_tokens"] for manifest in profile_rows
    ]
    if (
        any(quota != quotas[0] for quota in quotas)
        or max(totals) / min(totals) - 1 > 0.02
    ):
        raise ValueError("Halved profiles change matched composition or token volume")

    natural = parents["natural"]
    if original_count % 2:
        raise ValueError("Natural parent count must be even")

    rows = random.Random(NATURAL_SEED).sample(
        sorted(natural["documents"], key=lambda row: row["document_id"]),
        original_count // 2,
    )
    random.Random(NATURAL_ORDER_SEED).shuffle(rows)
    manifest = _manifest(
        natural, rows, hashes["natural"], NATURAL_SEED, "uniform_parent_subset"
    )
    manifest["selection"].update(
        source_order_seed=NATURAL_ORDER_SEED,
        eligible_document_count=len(natural["documents"]),
    )
    validate_workload_manifest(manifest)
    manifests[f"natural-{len(rows)}.json"] = manifest

    weak, weak_checks = _weak_members(
        parents["weak"], manifests[f"high-{len(rows)}.json"], hashes["weak"]
    )
    manifests.update(weak)
    return manifests, dict(
        format_version=1,
        kind="half_size_source_workloads",
        parent_sha256=hashes,
        seeds=dict(
            profiles=PROFILE_SEED,
            weak=WEAK_SEED,
            natural=NATURAL_SEED,
            natural_order=NATURAL_ORDER_SEED,
        ),
        profile_bounds=dict(
            cv_absolute=0.05, tokens_relative=0.01, pairwise_tokens_relative=0.02
        ),
        profile_checks=profile_checks,
        weak_bounds=WEAK_BOUNDS,
        weak_checks=weak_checks,
        unchanged_source_records=True,
        measured_timings_used=False,
    )
