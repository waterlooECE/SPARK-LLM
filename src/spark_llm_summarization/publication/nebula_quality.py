"""Publish checked automated quality-pilot scores."""

import csv
import json
import math
from pathlib import Path
from statistics import mean, median

from ..artifacts import file_sha256
from .nebula import FOLLOWUP_CAMPAIGN_ID

DIRECTORY = "evidence/nebula-quality-metric-1024"
INPUT_FILES = tuple(
    f"{DIRECTORY}/{name}"
    for name in ("manifest.json", "report.json", "scores.csv", "backend.json")
)
RUNS = (
    ("r001-s2048-b1", "2,048 × 1"),
    ("r001-s2048-b15", "2,048 × 15"),
    ("r001-s30720-b1", "30,720 × 1"),
)
TRUNCATION_FIELDS = (
    "source_embedding_sentences",
    "summary_embedding_sentences",
    "bart_source_candidates",
    "bart_targets",
)


def checked_quality_pilot(root: Path) -> dict:
    """Recompute paired descriptive scores from all checked pilot memberships."""
    directory = root / DIRECTORY
    manifest = json.loads((directory / "manifest.json").read_text())
    if (
        manifest["purpose"] != "automated_quality_metric_pilot"
        or manifest["campaign_id"] != FOLLOWUP_CAMPAIGN_ID
        or manifest["population"] != 500
        or manifest["output_budget"] != 1024
        or set(manifest["files"]) != {"report.json", "scores.csv", "backend.json"}
    ):
        raise ValueError("The automated pilot has a different declared scope")

    for name, expected in manifest["files"].items():
        if file_sha256(directory / name) != expected:
            raise ValueError(f"Changed automated pilot evidence: {name}")

    report = json.loads((directory / "report.json").read_text())
    backend = json.loads((directory / "backend.json").read_text())
    selection = report["selection"]
    documents = selection["document_ids"]
    run_ids = [run_id for run_id, _ in RUNS]
    if (
        report["campaign_id"] != FOLLOWUP_CAMPAIGN_ID
        or report["metric"] != "LongDocFACTScore/BARTScore"
        or report["complete"] is not True
        or report["setup_error"] is not None
        or report["failed_unique_outputs"] != 0
        or report["requested_pairs"] != 72
        or report["unique_documents"] != 24
        or len(documents) != 24
        or len(set(documents)) != 24
        or selection["seed"] != 852504
        or selection["method"] != "seeded_random_sample"
        or selection["run_ids"] != run_ids
        or report["backend"] != backend
    ):
        raise ValueError("The automated pilot is incomplete or changes its sample")

    expected_pairs = {(run_id, document) for run_id in run_ids for document in documents}
    memberships = {
        (row["run_id"], row["document_id"]): row for row in report["memberships"]
    }
    if len(report["memberships"]) != 72 or set(memberships) != expected_pairs:
        raise ValueError("The automated report omits or repeats a membership")

    scores = {}
    unique = {}
    with (directory / "scores.csv").open() as stream:
        for row in csv.DictReader(stream):
            pair = row["run_id"], row["document_id"]
            if pair not in memberships or pair in scores:
                raise ValueError("Pilot scores omit or repeat the declared pairs")

            member = memberships[pair]
            if any(
                row[key] != member[key]
                for key in ("score_key", "source_sha256", "summary_sha256")
            ):
                raise ValueError("Pilot score identity differs from original inputs")

            score = float(row["score"])
            truncation = {key: int(row[key]) for key in TRUNCATION_FIELDS}
            if (
                not math.isfinite(score)
                or any(value < 0 for value in truncation.values())
                or row["has_truncation"] != str(any(truncation.values()))
            ):
                raise ValueError("A pilot score or truncation record is invalid")

            value = dict(score=score, truncation=truncation)
            key = row["score_key"]
            if key in unique and unique[key] != value:
                raise ValueError("A shared pilot score has inconsistent observations")

            unique[key] = value
            scores[pair] = value

    if (
        set(scores) != expected_pairs
        or len(unique) != 63
        or report["unique_outputs"] != len(unique)
        or report["scored_unique_outputs"] != len(unique)
        or report["truncated_unique_outputs"]
        != sum(any(row["truncation"].values()) for row in unique.values())
    ):
        raise ValueError("Pilot scores do not cover all unique outputs")

    conditions = []
    for run_id, label in RUNS:
        rows = [scores[run_id, document] for document in documents]
        differences = [
            scores[run_id, document]["score"] - scores[run_ids[0], document]["score"]
            for document in documents
        ]
        average = mean(row["score"] for row in rows)
        truncated = sum(any(row["truncation"].values()) for row in rows)
        original = next(
            row for row in report["conditions"] if row["condition_id"] == run_id[5:]
        )
        if (
            original["scored_pairs"] != 24
            or original["requested_pairs"] != 24
            or original["truncated_pairs"] != truncated
            or not math.isclose(original["mean_score"], average, abs_tol=1e-12)
        ):
            raise ValueError("Pilot aggregates disagree with all document scores")

        conditions.append(
            dict(
                run_id=run_id,
                label=label,
                mean_score=average,
                mean_paired_change=mean(differences),
                median_paired_change=median(differences),
                min_paired_change=min(differences),
                max_paired_change=max(differences),
                truncated_pairs=truncated,
            )
        )

    table = [["Source × width", "Mean score", "Paired change", "Truncation"]]
    table.extend(
        [
            row["label"],
            f"{row['mean_score']:.5f}",
            f"{row['mean_paired_change']:+.5f}",
            f"{row['truncated_pairs']}/24",
        ]
        for row in conditions
    )
    return dict(
        campaign_id=FOLLOWUP_CAMPAIGN_ID,
        metric=report["metric"],
        selection=selection,
        population=500,
        output_budget=1024,
        memberships=72,
        unique_outputs=len(unique),
        truncated_unique_outputs=report["truncated_unique_outputs"],
        truncation_totals={
            key: sum(row["truncation"][key] for row in unique.values())
            for key in TRUNCATION_FIELDS
        },
        conditions=conditions,
        slide_table=table,
        backend=backend,
        interpretation="Descriptive automated scores only; quality preservation remains inconclusive. No calibrated quality-pass threshold or 256-token comparison.",
    )


def quality_pilot_latex(data: dict) -> str:
    """Render the same checked condition means as the native presentation table."""
    lines = [
        r"\begin{tabular}{lrrr}",
        r"\toprule",
        r"Source $\times$ width & Mean score & Paired change & Truncation \\",
        r"\midrule",
    ]
    for row in data["slide_table"][1:]:
        cells = [row[0].replace("×", r"$\times$"), *row[1:]]
        lines.append(" & ".join(cells) + r" \\")

    lines.extend([r"\bottomrule", r"\end{tabular}"])
    return "\n".join(lines) + "\n"
