"""Source-only candidate workload families for size sweeps and reduced weak scaling."""

from copy import deepcopy
import math
import statistics

from spark_llm_summarization.data.workloads import select_profile
from spark_llm_summarization.data.workload_manifest import (
    check_distribution,
    family_hash,
    quantiles,
    validate_records,
    validate_workload_manifest,
    workload_statistics,
)


def reference_targets(reference, quotas):
    targets = {}

    for source, count in quotas.items():
        values = sorted(
            row["source_token_count"]
            for row in reference["documents"]
            if row["source"] == source
        )
        targets[source] = []
        for i in range(count):
            position = (i + 0.5) / count * (len(values) - 1)
            left = int(position)
            right = min(left + 1, len(values) - 1)
            targets[source].append(
                values[left] + (values[right] - values[left]) * (position - left)
            )

    values = [value for rows in targets.values() for value in rows]
    mean = reference["statistics"]["mean_source_tokens"]
    cv = reference["statistics"]["length_cv"]
    old_mean = statistics.mean(values)
    deviation = statistics.pstdev(values)
    scale = mean * cv / deviation if deviation else 0

    for source, rows in targets.items():
        targets[source] = [mean + (value - old_mean) * scale for value in rows]

        if any(value <= 0 for value in targets[source]):
            raise ValueError(
                "Size too small to represent reference variability with positive lengths"
            )

    return targets


def build_size_family(
    index,
    reference,
    calibration,
    sizes,
    *,
    seed=42,
    mean_tolerance=0.02,
    cv_tolerance=0.15,
    quantile_tolerance=0.25,
):
    validate_workload_manifest(reference)
    validate_workload_manifest(calibration)

    if (
        reference["profile"] not in {"low", "moderate", "high"}
        or calibration["profile"] != "calibration"
    ):
        raise ValueError(
            "Choose a matched low/moderate/high reference and a separate calibration manifest"
        )

    if (
        index.get("format_version") != 1
        or index["metadata"] != reference["metadata"]
        or index["metadata"] != calibration["metadata"]
    ):
        raise ValueError("Family index/reference/calibration provenance differs")

    validate_records(index["records"])
    sizes = list(sizes)

    if (
        not sizes
        or any(type(count) is not int or count < 2 for count in sizes)
        or len(set(sizes)) != len(sizes)
        or type(seed) is not int
    ):
        raise ValueError(
            "Distinct document counts >=2 and an integer seed are required"
        )

    for value in (mean_tolerance, cv_tolerance, quantile_tolerance):
        if (
            type(value) not in (int, float)
            or not math.isfinite(value)
            or not 0 < value < 1
        ):
            raise ValueError(
                "Declare finite distribution tolerances between zero and one"
            )

    by_id = {r["document_id"]: r for r in index["records"]}

    for manifest in (reference, calibration):
        if any(by_id.get(row["document_id"]) != row for row in manifest["documents"]):
            raise ValueError(
                "Reference/calibration records differ from the pinned corpus index"
            )

    excluded = {r["text_sha256"] for r in calibration["documents"]}

    if excluded & {r["text_sha256"] for r in reference["documents"]}:
        raise ValueError("Reference and calibration overlap")

    unique = {}

    for row in sorted(index["records"], key=lambda r: r["document_id"]):
        if row["source_token_count"] > 0 and row["text_sha256"] not in excluded:
            unique.setdefault(row["text_sha256"], row)

    pool = list(unique.values())
    target = reference["statistics"]
    definition = dict(
        format_version=1,
        selection_method="reference_empirical_quantiles_scaled_mean_cv",
        profile=reference["profile"],
        sizes=sorted(sizes),
        seed=seed,
        index_sha256=family_hash(index),
        reference_sha256=family_hash(reference),
        calibration_sha256=family_hash(calibration),
        calibration_text_hashes=sorted(excluded),
        target_statistics=target,
        target_quantiles=quantiles(reference["documents"]),
        gao_fraction=target["source_counts"].get("GAO", 0) / target["document_count"],
        tolerances=dict(
            mean_relative=mean_tolerance,
            cv_absolute=cv_tolerance,
            quantile_mean_normalized=quantile_tolerance,
        ),
    )
    members = {}

    for count in sorted(sizes):
        gao = round(count * definition["gao_fraction"])
        quotas = dict(GAO=gao, CRS=count - gao)
        rows = select_profile(
            pool,
            quotas,
            target["mean_source_tokens"],
            target["length_cv"],
            seed,
            reference["profile"],
            source_targets=reference_targets(reference, quotas),
        )
        check_distribution(rows, definition)
        members[count] = deepcopy(rows)

    definition["member_sha256"] = {
        str(n): family_hash(rows) for n, rows in members.items()
    }
    identifier = family_hash(definition)
    result = {}

    for count, rows in members.items():
        selection = deepcopy(reference["selection"])
        source_quotas = {
            source: sum(row["source"] == source for row in rows)
            for source in ("GAO", "CRS")
        }
        selection.update(
            seed=seed,
            evaluation_document_count=count,
            calibration_document_count=len(calibration["documents"]),
            source_quotas=source_quotas,
        )
        manifest = dict(
            format_version=1,
            profile=reference["profile"],
            metadata=deepcopy(reference["metadata"]),
            selection=selection,
            documents=rows,
            statistics=workload_statistics(rows),
            workload_family=dict(id=identifier, definition=deepcopy(definition)),
        )
        validate_workload_manifest(manifest)
        result[count] = manifest

    return result
