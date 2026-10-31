"""Source-only candidate workload families for size sweeps and reduced weak scaling."""

from copy import deepcopy
import hashlib
import json
import math
import statistics
from spark_llm_summarization.data.workloads import (
    _select_profile,
    _validate_records,
    validate_workload_manifest,
    workload_statistics,
)


def family_hash(value):
    data = json.dumps(
        value, sort_keys=True, allow_nan=False, separators=(",", ":")
    ).encode()
    return hashlib.sha256(data).hexdigest()


def quantiles(rows):
    values = sorted(row["source_token_count"] for row in rows)

    def at(q):
        position = q * (len(values) - 1)
        left = int(position)
        right = min(left + 1, len(values) - 1)
        return values[left] + (values[right] - values[left]) * (position - left)

    return {str(q): at(q) for q in (0.1, 0.25, 0.5, 0.75, 0.9)}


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


def check_distribution(rows, definition):
    stats = workload_statistics(rows)
    target = definition["target_statistics"]
    limits = definition["tolerances"]
    if (
        abs(stats["mean_source_tokens"] / target["mean_source_tokens"] - 1)
        > limits["mean_relative"]
    ):
        raise ValueError("Workload-size family cannot meet mean/token-volume tolerance")

    if abs(stats["length_cv"] - target["length_cv"]) > limits["cv_absolute"]:
        raise ValueError(
            "Workload-size family cannot meet CV tolerance; choose a larger size"
        )

    for quantile, value in quantiles(rows).items():
        normalized_error = (
            abs(value - definition["target_quantiles"][quantile])
            / target["mean_source_tokens"]
        )
        if normalized_error > limits["quantile_mean_normalized"]:
            raise ValueError(
                "Workload-size family cannot meet empirical quantile tolerance"
            )

    expected_gao = round(len(rows) * definition["gao_fraction"])
    if sum(row["source"] == "GAO" for row in rows) != expected_gao:
        raise ValueError(
            "Workload-size source composition differs from declared rounding rule"
        )

    if {r["text_sha256"] for r in rows} & set(definition["calibration_text_hashes"]):
        raise ValueError("Workload-size family overlaps calibration source content")


def validate_size_member(manifest):
    family = manifest["workload_family"]
    definition = family["definition"]
    rows = manifest["documents"]
    if (
        manifest["profile"] != definition["profile"]
        or family["id"] != family_hash(definition)
        or str(len(rows)) not in definition["member_sha256"]
    ):
        raise ValueError("Changed workload-size family definition/level")
    if definition["member_sha256"][str(len(rows))] != family_hash(rows):
        raise ValueError("Workload-size family document membership changed")
    check_distribution(rows, definition)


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

    _validate_records(index["records"])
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
        rows = _select_profile(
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
