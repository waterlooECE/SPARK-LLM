"""Pinned ROUGE-L and preselected, blinded review exports; human scores stay blank."""

import hashlib
from importlib import metadata
import json
from pathlib import Path
import random


def select_review_documents(document_ids, *, count, seed):
    identifiers = sorted(document_ids)

    if len(set(identifiers)) != len(identifiers):
        raise ValueError("Duplicate review document IDs")

    random.Random(seed).shuffle(identifiers)

    return identifiers[:count]


def score_summaries(documents, summaries):
    from rouge_score.rouge_scorer import RougeScorer

    if metadata.version("rouge-score") != "0.1.2":
        raise ValueError("ROUGE implementation differs from the pinned metric")

    by_id = {row["document_id"]: row["summary"] for row in summaries}

    if len(by_id) != len(summaries) or set(by_id) != {
        d["document_id"] for d in documents
    }:
        raise ValueError("Quality inputs do not cover the corpus exactly once")

    scorer = RougeScorer(["rougeL"], use_stemmer=True)
    rows = []

    for document in documents:
        text, reference = by_id[document["document_id"]], document["reference_summary"]

        if not text.strip() or not reference.strip():
            raise ValueError("Empty generated summary or reference")

        scores = scorer.score(reference, text)["rougeL"]
        rows.append(
            dict(
                document_id=document["document_id"],
                precision=scores.precision,
                recall=scores.recall,
                fmeasure=scores.fmeasure,
                summary_sha256=hashlib.sha256(text.encode()).hexdigest(),
                reference_sha256=hashlib.sha256(reference.encode()).hexdigest(),
            )
        )

    return dict(
        metric="rougeL",
        implementation="rouge-score",
        version=metadata.version("rouge-score"),
        nltk_version=metadata.version("nltk"),
        use_stemmer=True,
        aggregation="document_macro_mean",
        per_document=rows,
        mean={
            key: sum(row[key] for row in rows) / len(rows)
            for key in ("precision", "recall", "fmeasure")
        },
        human_review_status="pending",
        rubric_version="support-coverage-coherence-v1",
    )


def saved_quality_inputs(output):
    """Return saved documents and summaries after verifying provenance hashes.

    Reject changed source/reference content or summaries that differ from the
    accepted outputs before any quality scoring uses them.
    """
    output = Path(output)

    def read(name):
        return json.loads((output / name).read_text())

    documents, summaries = read("corpus.json"), read("summaries.json")
    expected = {d["document_id"]: d for d in read("input-manifest.json")["documents"]}

    if len(documents) != len(expected) or {d["document_id"] for d in documents} != set(
        expected
    ):
        raise ValueError("Saved quality corpus differs from the input manifest")

    for document in documents:
        for field, digest in (
            ("text", "text_sha256"),
            ("reference_summary", "reference_sha256"),
        ):
            if (
                hashlib.sha256(document[field].encode()).hexdigest()
                != expected[document["document_id"]][digest]
            ):
                raise ValueError(
                    "Saved source/reference checksum differs from input manifest"
                )

    accepted_hashes = read("accepted.json")["summaries"]

    if {
        d["document_id"]: hashlib.sha256(d["summary"].encode()).hexdigest()
        for d in summaries
    } != accepted_hashes:
        raise ValueError("Saved summaries differ from accepted output hashes")

    return documents, summaries


def evaluate_run(output):
    output = Path(output)
    documents, summaries = saved_quality_inputs(output)
    result = score_summaries(documents, summaries)
    (output / "quality.json").write_text(
        json.dumps(result, indent=2, allow_nan=False) + "\n"
    )

    return result


def export_review(runs, destination, *, seed=42):
    """Mix conditions into one reviewer artifact; retain the separate key privately."""
    destination = Path(destination)
    destination.mkdir(parents=True, exist_ok=False)
    cases, key = [], {}
    seen = set()

    for run in runs:
        run = Path(run)

        def read(name):
            return json.loads((run / name).read_text())

        if not read("accepted.json")["success"]:
            raise ValueError("Only complete runs can be exported for review")

        run_id = read("raw/session.json")["run_id"]

        if run_id in seen:
            raise ValueError("Duplicate review run")

        seen.add(run_id)
        documents = {d["document_id"]: d for d in read("corpus.json")}
        summaries = {d["document_id"]: d["summary"] for d in read("summaries.json")}
        for identifier in read("review-selection.json")["document_ids"]:
            case = hashlib.sha256(f"{seed}/{run_id}/{identifier}".encode()).hexdigest()[
                :16
            ]
            document = documents[identifier]
            cases.append(
                dict(
                    case_id=case,
                    report=document["text"],
                    reference=document["reference_summary"],
                    summary=summaries[identifier],
                    factual_support=None,
                    coverage=None,
                    coherence=None,
                    notes="",
                )
            )
            key[case] = dict(
                run_id=run_id, run_directory=str(run.resolve()), document_id=identifier
            )

    random.Random(seed).shuffle(cases)
    reviewer = dict(
        rubric_version="support-coverage-coherence-v1",
        instructions="Rate each dimension independently from 0 to 2. Use the source report for factual support, and the report/reference for coverage. Leave uncertain ratings blank and explain in notes.",
        rubric=dict(
            factual_support={
                "0": "Major unsupported or contradicted claims",
                "1": "Some unsupported or unclear claims",
                "2": "Main claims supported by the report",
            },
            coverage={
                "0": "Misses most central findings",
                "1": "Covers some central findings with important omissions",
                "2": "Covers the main findings within the summary budget",
            },
            coherence={
                "0": "Difficult to follow or contradictory",
                "1": "Understandable with repetition or organization problems",
                "2": "Clear and well organized",
            },
        ),
        cases=cases,
    )
    (destination / "reviewer.json").write_text(json.dumps(reviewer, indent=2) + "\n")
    (destination / "answer-key.json").write_text(
        json.dumps(dict(seed=seed, cases=key), indent=2) + "\n"
    )

    return reviewer
