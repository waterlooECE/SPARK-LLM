"""Shared source-only workload records, statistics and manifest validation."""

from collections import Counter
import hashlib
import json
import statistics


def text_hash(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def workload_statistics(records: list[dict]) -> dict:
    """Describe source lengths and source counts without generated outputs."""
    lengths = [row["source_token_count"] for row in records]
    mean = statistics.mean(lengths) if lengths else 0

    return {
        "document_count": len(lengths),
        "total_source_tokens": sum(lengths),
        "mean_source_tokens": mean,
        "median_source_tokens": statistics.median(lengths) if lengths else 0,
        "min_source_tokens": min(lengths, default=0),
        "max_source_tokens": max(lengths, default=0),
        "length_cv": statistics.pstdev(lengths) / mean if mean else 0,
        "source_counts": dict(
            sorted(Counter(row["source"] for row in records).items())
        ),
    }


def validate_records(records: list[dict], *, positive_tokens: bool = False) -> None:
    """Validate corpus records, requiring nonempty source tokens for manifests."""
    if not records:
        raise ValueError("A corpus or workload cannot be empty")

    ids = set()

    for row in records:
        identifier = row.get("document_id")

        if not isinstance(identifier, str) or not identifier or identifier in ids:
            raise ValueError(f"Missing or duplicate document ID: {identifier!r}")

        ids.add(identifier)

        if row.get("source") not in {"GAO", "CRS"}:
            raise ValueError(f"Invalid source for {identifier}")

        count = row.get("source_token_count")

        if type(count) is not int or count < 0 or (positive_tokens and count == 0):
            raise ValueError(f"Invalid source token count for {identifier}")

        for key in ("text_sha256", "reference_sha256"):
            value = row.get(key, "")

            if (
                not isinstance(value, str)
                or len(value) != 64
                or any(c not in "0123456789abcdef" for c in value)
            ):
                raise ValueError(f"Invalid {key} for {identifier}")


def eligible_records(records: list[dict]) -> tuple[list[dict], dict]:
    """Keep the first document ID per nonempty source, regardless of input order."""
    unique, empty = {}, 0
    for row in sorted(records, key=lambda record: record["document_id"]):
        if row["source_token_count"] == 0:
            empty += 1
        else:
            unique.setdefault(row["text_sha256"], row)

    return list(unique.values()), dict(
        excluded_empty_reports=empty,
        excluded_duplicate_texts=len(records) - empty - len(unique),
    )


def _validate_natural_selection(rows, selection):
    if (
        selection.get("method") != "uniform_without_replacement"
        or type(selection.get("seed")) is not int
    ):
        raise ValueError(
            "Natural workloads require a seeded uniform sample without replacement"
        )

    if any(
        key in selection
        for key in ("source_quotas", "target_cvs", "target_mean_source_tokens")
    ):
        raise ValueError(
            "Natural workloads cannot impose source quotas or length targets"
        )

    for key, minimum in (
        ("evaluation_document_count", 2),
        ("calibration_document_count", 1),
        ("eligible_document_count", len(rows)),
        ("excluded_empty_reports", 0),
        ("excluded_duplicate_texts", 0),
        ("excluded_calibration_reports", 1),
    ):
        value = selection.get(key)

        if type(value) is not int or value < minimum:
            raise ValueError(f"Invalid natural-workload selection count: {key}")

    excluded = selection.get("calibration_text_hashes")

    if (
        not isinstance(excluded, list)
        or not excluded
        or any(
            not isinstance(value, str)
            or len(value) != 64
            or any(c not in "0123456789abcdef" for c in value)
            for value in excluded
        )
        or excluded != sorted(set(excluded))
        or len(excluded) != selection["excluded_calibration_reports"]
        or len(excluded) > selection["calibration_document_count"]
    ):
        raise ValueError("Invalid calibration exclusion hashes in natural workload")

    hashes = {row["text_sha256"] for row in rows}

    if len(hashes) != len(rows) or hashes & set(excluded):
        raise ValueError(
            "Natural workload repeats source content or overlaps calibration"
        )

    fresh_controls = {
        "previous_benchmark_text_hashes",
        "excluded_previously_benchmarked_sources",
        "source_order_seed",
    }
    if not fresh_controls.intersection(selection):
        return

    if not fresh_controls.issubset(selection):
        raise ValueError(
            "Fresh natural workloads need benchmark exclusions and an order seed"
        )

    previous = selection["previous_benchmark_text_hashes"]
    previous_count = selection["excluded_previously_benchmarked_sources"]
    if (
        type(selection["source_order_seed"]) is not int
        or type(previous_count) is not int
        or previous_count < 1
        or not isinstance(previous, list)
        or any(
            not isinstance(value, str)
            or len(value) != 64
            or any(character not in "0123456789abcdef" for character in value)
            for value in previous
        )
        or previous != sorted(set(previous))
        or len(previous) != previous_count
        or set(previous) & set(excluded)
    ):
        raise ValueError(
            "Invalid prior benchmark exclusions or fresh source-order seed"
        )

    if hashes & set(previous):
        raise ValueError(
            "Fresh natural workload overlaps prior benchmark source content"
        )


def validate_workload_manifest(manifest: dict) -> list[dict]:
    """Check source-only selection controls without loading a tokenizer or model."""
    if manifest.get("format_version") != 1:
        raise ValueError("Unsupported workload manifest format")

    rows = manifest["documents"]
    validate_records(rows, positive_tokens=True)
    profile = manifest["profile"]

    if profile not in {"calibration", "low", "moderate", "high", "natural"}:
        raise ValueError(f"Unknown workload profile: {profile}")

    selection = manifest["selection"]
    count_key = (
        "calibration_document_count"
        if profile == "calibration"
        else "evaluation_document_count"
    )

    if len(rows) != selection[count_key]:
        raise ValueError("Document count differs from selection controls")

    if profile == "natural":
        _validate_natural_selection(rows, selection)
    elif profile != "calibration":
        actual = Counter(row["source"] for row in rows)

        if any(
            actual[source] != count
            for source, count in selection["source_quotas"].items()
        ):
            raise ValueError("Source composition differs from selection controls")

    if manifest["statistics"] != workload_statistics(rows):
        raise ValueError("Statistics do not match manifest contents")

    if "workload_family" in manifest:
        validate_size_member(manifest)

    return rows


def family_hash(value):
    """Hash compact sorted JSON, preserving the workload-family identity format."""
    data = json.dumps(
        value, sort_keys=True, allow_nan=False, separators=(",", ":")
    ).encode()

    return hashlib.sha256(data).hexdigest()


def quantiles(rows):
    """Interpolate the fixed source-length quantiles used in family comparisons."""
    values = sorted(row["source_token_count"] for row in rows)

    def at(q):
        position = q * (len(values) - 1)
        left = int(position)
        right = min(left + 1, len(values) - 1)

        return values[left] + (values[right] - values[left]) * (position - left)

    return {str(q): at(q) for q in (0.1, 0.25, 0.5, 0.75, 0.9)}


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
    """Check family identity, document membership and declared distribution bounds."""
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
