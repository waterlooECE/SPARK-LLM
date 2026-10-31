"""Source-only indexing, matched and natural workload selection, and replay."""

from bisect import bisect_left
from collections import Counter
from copy import deepcopy
import math
import random
import statistics

from spark_llm_summarization.data.workload_manifest import (
    text_hash,
    validate_records,
    validate_workload_manifest,
    workload_statistics,
)


def document_metadata(document, tokenizer):
    if document.source not in {"GAO", "CRS"}:
        raise ValueError(f"Unsupported source: {document.source}")

    return {
        "document_id": document.document_id,
        "source": document.source,
        "source_token_count": tokenizer.count_tokens(document.text),
        "text_sha256": text_hash(document.text),
        "reference_sha256": text_hash(document.reference_summary),
    }


def build_corpus_index(documents, tokenizer, *, metadata, on_progress=None):
    records = []
    for document in documents:
        records.append(document_metadata(document, tokenizer))

        if on_progress is not None and len(records) % 500 == 0:
            on_progress(len(records))

    validate_records(records)

    if not records:
        raise ValueError("Cannot index an empty corpus")

    return {
        "format_version": 1,
        "metadata": deepcopy(metadata),
        "records": records,
        "statistics": workload_statistics(records),
    }


def _cv(total, squares, count):
    mean = total / count

    return math.sqrt(max(0, squares / count - mean * mean)) / mean if mean else 0


def select_profile(pool, quotas, mean, cv, seed, profile, *, source_targets=None):
    """Nearest real reports to lognormal length targets, then repair token totals."""
    ties = {
        row["document_id"]: text_hash(f"{seed}:{profile}:{row['document_id']}")
        for row in pool
    }
    selected = []
    used = set()
    sigma = math.sqrt(math.log1p(cv * cv))

    for source, count in quotas.items():
        if count == 0:
            continue

        candidates = [row for row in pool if row["source"] == source]

        if len(candidates) < count:
            raise ValueError(f"Not enough distinct {source} reports for {profile}")

        targets = (
            source_targets[source]
            if source_targets is not None
            else [
                math.exp(sigma * statistics.NormalDist().inv_cdf((i + 0.5) / count))
                for i in range(count)
            ]
        )
        scale = 1 if source_targets is not None else mean / statistics.mean(targets)
        for target in targets:
            row = min(
                (r for r in candidates if r["document_id"] not in used),
                key=lambda r: (
                    abs(r["source_token_count"] - target * scale),
                    ties[r["document_id"]],
                ),
            )
            selected.append(row)
            used.add(row["document_id"])

    count = len(selected)
    target_total = round(mean * count)
    total = sum(row["source_token_count"] for row in selected)
    squares = sum(row["source_token_count"] ** 2 for row in selected)
    pools = {
        source: sorted(
            (r for r in pool if r["source"] == source),
            key=lambda r: (r["source_token_count"], r["document_id"]),
        )
        for source in quotas
    }
    lengths = {
        source: [r["source_token_count"] for r in rows]
        for source, rows in pools.items()
    }

    for _ in range(32):
        if total == target_total:
            break

        baseline = (abs(total - target_total), abs(_cv(total, squares, count) - cv))
        best = None
        for i, old in enumerate(selected):
            source = old["source"]
            old_length = old["source_token_count"]
            position = bisect_left(lengths[source], old_length + target_total - total)
            for row in pools[source][
                max(0, position - count - 2) : position + count + 2
            ]:
                if row["document_id"] in used:
                    continue

                new_total = total - old_length + row["source_token_count"]
                new_squares = squares - old_length**2 + row["source_token_count"] ** 2
                score = (
                    abs(new_total - target_total),
                    abs(_cv(new_total, new_squares, count) - cv),
                )
                key = (*score, ties[row["document_id"]], i)

                if score < baseline and (best is None or key < best[0]):
                    best = (key, i, row, new_total, new_squares)

        if best is None:
            break

        _, i, row, total, squares = best
        used.remove(selected[i]["document_id"])
        used.add(row["document_id"])
        selected[i] = row

    selected.sort(key=lambda row: ties[row["document_id"]])

    return selected


def _eligible_records(records):
    """Keep one stable representative per nonempty source text."""
    unique, empty = {}, 0
    for row in sorted(records, key=lambda r: r["document_id"]):
        if row["source_token_count"] == 0:
            empty += 1
        else:
            unique.setdefault(row["text_sha256"], row)

    return list(unique.values()), dict(
        excluded_empty_reports=empty,
        excluded_duplicate_texts=len(records) - empty - len(unique),
    )


def build_workloads(
    index,
    *,
    document_count=48,
    calibration_count=8,
    seed=42,
    gao_count=None,
    target_mean=None,
    target_cvs=(0.1, 0.5, 1.0),
    token_tolerance=0.02,
):
    if index.get("format_version") != 1:
        raise ValueError("Unsupported corpus index format")

    records = index["records"]
    validate_records(records)

    if type(document_count) is not int or document_count < 2:
        raise ValueError("Evaluation document count must be at least two")

    if type(calibration_count) is not int or calibration_count < 1:
        raise ValueError("Calibration count must be positive")

    if not 0 < token_tolerance < 1:
        raise ValueError("Token tolerance must be between zero and one")

    if (
        len(target_cvs) != 3
        or any(not math.isfinite(x) or x < 0 for x in target_cvs)
        or not target_cvs[0] < target_cvs[1] < target_cvs[2]
    ):
        raise ValueError("Specify three increasing, finite CV targets")

    pool, exclusions = _eligible_records(records)

    if len(pool) < calibration_count + document_count:
        raise ValueError("Not enough distinct nonempty reports")

    random.Random(seed).shuffle(pool)
    calibration, pool = pool[:calibration_count], pool[calibration_count:]
    counts = Counter(row["source"] for row in pool)

    if gao_count is None:
        gao_count = round(document_count * counts["GAO"] / len(pool))

    if type(gao_count) is not int or not 0 <= gao_count <= document_count:
        raise ValueError("GAO count must lie between zero and the evaluation size")

    quotas = {"GAO": gao_count, "CRS": document_count - gao_count}
    mean = (
        target_mean
        if target_mean is not None
        else statistics.mean(r["source_token_count"] for r in pool)
    )

    if not math.isfinite(mean) or mean <= 0:
        raise ValueError("Target mean must be positive and finite")

    selection = {
        "seed": seed,
        "evaluation_document_count": document_count,
        "calibration_document_count": calibration_count,
        "source_quotas": quotas,
        "target_mean_source_tokens": mean,
        "target_cvs": list(target_cvs),
        "pairwise_token_tolerance": token_tolerance,
        **exclusions,
    }

    def manifest(profile, rows):
        return {
            "format_version": 1,
            "profile": profile,
            "metadata": deepcopy(index["metadata"]),
            "selection": deepcopy(selection),
            "documents": deepcopy(rows),
            "statistics": workload_statistics(rows),
        }

    result = {"calibration": manifest("calibration", calibration)}

    for profile, cv in zip(("low", "moderate", "high"), target_cvs):
        result[profile] = manifest(
            profile, select_profile(pool, quotas, mean, cv, seed, profile)
        )

    evaluation = [result[name]["statistics"] for name in ("low", "moderate", "high")]
    totals = [row["total_source_tokens"] for row in evaluation]

    if max(totals) / min(totals) - 1 > token_tolerance:
        raise ValueError(
            "Cannot match token volumes at this size/mean/tolerance; adjust calibration inputs"
        )

    cvs = [row["length_cv"] for row in evaluation]

    if not cvs[0] < cvs[1] < cvs[2]:
        raise ValueError("Selected workloads do not have increasing length variability")

    return result


def build_natural_workload(index, calibration, *, document_count=48, seed=42):
    """Sample whole reports uniformly without replacement, excluding calibration."""
    if index.get("format_version") != 1:
        raise ValueError("Unsupported corpus index format")

    records = index["records"]
    validate_records(records)
    calibration_rows = validate_workload_manifest(calibration)

    if calibration["profile"] != "calibration":
        raise ValueError("Natural selection requires an existing calibration manifest")

    if index["metadata"] != calibration["metadata"]:
        raise ValueError("Corpus index and calibration provenance differ")

    if type(document_count) is not int or document_count < 2 or type(seed) is not int:
        raise ValueError(
            "Natural selection requires a document count >=2 and an integer seed"
        )

    by_id = {row["document_id"]: row for row in records}

    if any(by_id.get(row["document_id"]) != row for row in calibration_rows):
        raise ValueError("Calibration records differ from the corpus index")

    excluded_hashes = sorted({row["text_sha256"] for row in calibration_rows})
    excluded = set(excluded_hashes)
    unique, exclusions = _eligible_records(records)
    pool = [row for row in unique if row["text_sha256"] not in excluded]

    if len(pool) < document_count:
        raise ValueError(
            "Not enough distinct nonempty reports after calibration exclusion"
        )

    rows = random.Random(seed).sample(pool, document_count)
    manifest = dict(
        format_version=1,
        profile="natural",
        metadata=deepcopy(index["metadata"]),
        selection=dict(
            method="uniform_without_replacement",
            seed=seed,
            evaluation_document_count=document_count,
            calibration_document_count=len(calibration_rows),
            eligible_document_count=len(pool),
            calibration_text_hashes=excluded_hashes,
            excluded_calibration_reports=len(unique) - len(pool),
            **exclusions,
        ),
        documents=deepcopy(rows),
        statistics=workload_statistics(rows),
    )
    validate_workload_manifest(manifest)

    return manifest


def verify_workloads(manifests, documents, tokenizer):
    """Reload immutable documents once and verify hashes, lengths and membership."""
    expected = {}
    evaluation_hashes, calibration_hashes = set(), set()

    for name, manifest in manifests.items():
        rows = validate_workload_manifest(manifest)
        for row in rows:
            identifier = row["document_id"]

            if identifier in expected and expected[identifier] != row:
                raise ValueError(f"Conflicting metadata for {identifier}")

            expected[identifier] = row
            target = (
                calibration_hashes
                if manifest["profile"] == "calibration"
                else evaluation_hashes
            )
            target.add(row["text_sha256"])

    if calibration_hashes & evaluation_hashes:
        raise ValueError("Calibration and evaluation contain the same source content")

    found, seen = {}, set()

    for document in documents:
        identifier = document.document_id

        if identifier in seen:
            raise ValueError(f"Duplicate source document: {identifier}")

        seen.add(identifier)

        if identifier in expected:
            if document_metadata(document, tokenizer) != expected[identifier]:
                raise ValueError(
                    f"Source content, reference or token count changed: {identifier}"
                )

            found[identifier] = document

    if expected.keys() - found.keys():
        raise ValueError(f"Missing documents: {sorted(expected.keys() - found.keys())}")

    return {
        name: [found[row["document_id"]] for row in manifest["documents"]]
        for name, manifest in manifests.items()
    }
