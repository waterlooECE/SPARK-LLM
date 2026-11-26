"""Replay fresh natural selections against independently retained source exclusions."""

from copy import deepcopy
import hashlib
from itertools import combinations
import json
import random

from .workload_manifest import (
    eligible_records,
    family_hash,
    validate_records,
    validate_workload_manifest,
    workload_statistics,
)


def _checked_rows(
    manifest: dict, index: dict, by_id: dict, index_hash: str
) -> list[dict]:
    rows = validate_workload_manifest(manifest)
    if manifest.get("metadata") != index["metadata"]:
        raise ValueError("Historical workload and corpus-index provenance differ")

    family = manifest.get("workload_family")
    matches_index = (
        family["definition"].get("index_sha256") == family_hash(index)
        if family is not None
        else manifest.get("corpus_index_sha256") == index_hash
    )
    if not matches_index:
        raise ValueError("Historical workload and corpus-index checksum differ")

    for row in rows:
        if by_id.get(row["document_id"]) != row:
            raise ValueError(
                f"Historical source record differs from the index: {row['document_id']}"
            )

    return rows


def _fresh_source_pool(
    index_bytes, calibration_guard, benchmark_manifests, calibrations
):
    index = json.loads(index_bytes)
    if index.get("format_version") != 1:
        raise ValueError("Unsupported corpus index format")

    records = index["records"]
    validate_records(records)
    if index.get("statistics") != workload_statistics(records):
        raise ValueError("Corpus-index statistics differ from its records")

    if not benchmark_manifests or not calibrations:
        raise ValueError(
            "Fresh selection needs retained benchmark and calibration inputs"
        )

    index_hash = hashlib.sha256(index_bytes).hexdigest()
    by_id = {row["document_id"]: row for row in records}
    benchmark_hashes, calibration_hashes = set(), set()

    for manifest in benchmark_manifests:
        if manifest.get("profile") == "calibration":
            raise ValueError("Benchmark exclusions cannot use a calibration workload")

        rows = _checked_rows(manifest, index, by_id, index_hash)
        benchmark_hashes.update(row["text_sha256"] for row in rows)
        calibration_hashes.update(
            manifest["selection"].get("calibration_text_hashes", [])
        )

    for manifest in calibrations:
        if manifest.get("profile") != "calibration":
            raise ValueError("Calibration exclusions require calibration workloads")

        rows = _checked_rows(manifest, index, by_id, index_hash)
        calibration_hashes.update(row["text_sha256"] for row in rows)

    guard_rows = _checked_rows(calibration_guard, index, by_id, index_hash)
    if calibration_guard.get("profile") != "calibration":
        raise ValueError("The source guard must be a calibration workload")

    guard_hashes = {row["text_sha256"] for row in guard_rows}
    if guard_hashes != calibration_hashes or len(guard_hashes) != len(guard_rows):
        raise ValueError(
            "Calibration guard differs from retained calibration exclusions"
        )

    if benchmark_hashes & calibration_hashes:
        raise ValueError("Historical benchmark and calibration sources overlap")

    unique, exclusions = eligible_records(records)
    known_hashes = {row["text_sha256"] for row in unique}
    if not calibration_hashes <= known_hashes:
        raise ValueError("A retained calibration exclusion is absent from the index")

    excluded = calibration_hashes | benchmark_hashes
    pool = sorted(
        (row for row in unique if row["text_sha256"] not in excluded),
        key=lambda row: row["document_id"],
    )
    selection = dict(
        method="uniform_without_replacement",
        calibration_document_count=len(guard_rows),
        eligible_document_count=len(pool),
        calibration_text_hashes=sorted(calibration_hashes),
        previous_benchmark_text_hashes=sorted(benchmark_hashes),
        excluded_calibration_reports=len(calibration_hashes),
        excluded_previously_benchmarked_sources=len(benchmark_hashes),
        **exclusions,
    )

    return index, pool, selection, index_hash


def _sample_manifest(
    index, pool, selection, index_hash, document_count, seed, order_seed
):
    if type(document_count) is not int or not 2 <= document_count <= len(pool):
        raise ValueError(
            "Fresh workload count must be between two and the eligible pool size"
        )

    if type(seed) is not int or type(order_seed) is not int:
        raise ValueError("Sampling and source-order seeds must be integers")

    rows = random.Random(seed).sample(pool, document_count)
    random.Random(order_seed).shuffle(rows)
    manifest = dict(
        format_version=1,
        profile="natural",
        corpus_index_sha256=index_hash,
        metadata=deepcopy(index["metadata"]),
        selection=dict(
            selection,
            evaluation_document_count=document_count,
            seed=seed,
            source_order_seed=order_seed,
        ),
        documents=deepcopy(rows),
        statistics=workload_statistics(rows),
    )
    validate_workload_manifest(manifest)

    return manifest


def build_fresh_natural_workload(
    index_bytes: bytes,
    calibration_guard: dict,
    benchmark_manifests: list[dict],
    calibrations: list[dict],
    *,
    document_count: int,
    seed: int,
    source_order_seed: int,
) -> dict:
    """Select unchanged reports after checking exclusions against historical inputs."""
    index, pool, selection, index_hash = _fresh_source_pool(
        index_bytes, calibration_guard, benchmark_manifests, calibrations
    )

    return _sample_manifest(
        index, pool, selection, index_hash, document_count, seed, source_order_seed
    )


def replay_fresh_workloads(
    index_bytes: bytes,
    manifests: dict[str, dict],
    calibration_guard: dict,
    benchmark_manifests: list[dict],
    calibrations: list[dict],
) -> dict:
    """Verify exact source membership/order and report overlap without rewriting inputs."""
    if not manifests:
        raise ValueError("No fresh workload manifests were supplied")

    index, pool, selection, index_hash = _fresh_source_pool(
        index_bytes, calibration_guard, benchmark_manifests, calibrations
    )
    checked = {}
    source_sets = {}
    for name, manifest in manifests.items():
        validate_workload_manifest(manifest)
        controls = manifest["selection"]
        expected = _sample_manifest(
            index,
            pool,
            selection,
            index_hash,
            controls["evaluation_document_count"],
            controls["seed"],
            controls.get("source_order_seed"),
        )
        allowed = set(expected["selection"]) | {"source_pool_verification"}
        if set(controls) - allowed:
            raise ValueError(
                f"Fresh workload declares unsupported selection controls: {name}"
            )

        for field in (
            "format_version",
            "profile",
            "metadata",
            "corpus_index_sha256",
            "documents",
            "statistics",
        ):
            if manifest.get(field) != expected[field]:
                raise ValueError(f"Fresh workload replay differs: {name}/{field}")

        if any(
            controls.get(key) != value for key, value in expected["selection"].items()
        ):
            raise ValueError(
                f"Fresh workload exclusions or selection counts differ: {name}"
            )

        source_sets[name] = {row["text_sha256"] for row in manifest["documents"]}
        checked[name] = dict(
            document_count=len(manifest["documents"]),
            sampling_seed=controls["seed"],
            source_order_seed=controls["source_order_seed"],
            statistics=manifest["statistics"],
        )

    return dict(
        format_version=1,
        corpus_index_sha256=index_hash,
        corpus_records=len(index["records"]),
        unique_nonempty_sources=len(pool)
        + selection["excluded_calibration_reports"]
        + selection["excluded_previously_benchmarked_sources"],
        exclusions=selection,
        workloads=checked,
        distinct_selected_sources=len(set().union(*source_sets.values())),
        pairwise_source_overlap={
            f"{left}/{right}": len(source_sets[left] & source_sets[right])
            for left, right in combinations(source_sets, 2)
        },
        verification="Exact ordered records, provenance, statistics and exclusion replay",
        raw_source_text_reloaded=False,
    )
