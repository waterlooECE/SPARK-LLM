"""Prepare and score saved summaries without importing any experiment launcher."""

from contextlib import contextmanager
import fcntl
import json
import math
from pathlib import Path
import random
import statistics
import time

from ..artifacts import digest, file_sha256
from .longdoc_assets import text_sha256
from .quality import saved_quality_inputs


def _write_json(path: Path, value: dict) -> None:
    path.write_text(json.dumps(value, indent=2, allow_nan=False) + "\n")


@contextmanager
def _completed_copy(campaign: Path):
    for directory in (campaign, campaign.parent):
        status = directory / "status.json"
        if status.exists() and json.loads(status.read_text()).get("state") == "running":
            raise ValueError("Select a completed local copy, not an active campaign")

    lock = campaign / ".runner.lock"
    if not lock.exists():
        yield
        return

    with lock.open("rb") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise ValueError("A runner is using the selected local campaign") from error

        try:
            yield
        finally:
            fcntl.flock(stream, fcntl.LOCK_UN)


def _verify_files(files: dict) -> None:
    for name, expected in files.items():
        if file_sha256(Path(name)) != expected:
            raise ValueError(f"Saved evaluator input changed: {name}")


def prepare_pilot(
    campaign: Path,
    output: Path,
    run_ids: list[str],
    *,
    document_ids: list[str] | None = None,
    sample_count: int = 3,
    seed: int = 852504,
) -> dict:
    """Freeze matched source/summary inputs before model scoring begins.

    Explicit IDs are targeted feasibility examples. Otherwise a fixed-seed
    sample is selected from the common document set. Repetitions remain mapped
    to their original runs; identical source/summary pairs can share a score.
    """
    campaign, output = campaign.resolve(), output.resolve()
    if output.exists() or output.is_relative_to(campaign):
        raise ValueError("Use a new output directory outside the original campaign")

    if not run_ids or len(run_ids) != len(set(run_ids)) or sample_count < 1:
        raise ValueError("Select unique run IDs and a positive sample count")

    with _completed_copy(campaign):
        prepared = _prepare_inputs(campaign, run_ids, document_ids, sample_count, seed)

    output.mkdir(parents=True)
    _write_json(output / "inputs.json", prepared)
    return prepared


def _prepare_inputs(campaign, run_ids, document_ids, sample_count, seed):
    plan_path = campaign / "plan.json"
    files = {str(plan_path): file_sha256(plan_path)}
    plan = json.loads(plan_path.read_text())
    planned = {row["run_id"]: row for row in plan["order"]}
    selected, common_ids = [], None

    for run_id in run_ids:
        if run_id not in planned:
            raise ValueError(f"Run is absent from the frozen plan: {run_id}")

        candidates = []
        for path in (campaign / "attempts" / run_id).glob("*/result/accepted.json"):
            if not path.resolve().is_relative_to(campaign):
                raise ValueError("Saved attempt escapes the selected campaign")
            if json.loads(path.read_text()).get("success") is True:
                candidates.append(path.parent)

        if len(candidates) != 1:
            raise ValueError(f"Need exactly one accepted saved attempt: {run_id}")

        result = candidates[0]
        for name in ("corpus", "summaries", "accepted", "input-manifest"):
            path = result / f"{name}.json"
            files[str(path)] = file_sha256(path)

        documents, summaries = saved_quality_inputs(result)
        sources = {row["document_id"]: row for row in documents}
        outputs = {row["document_id"]: row["summary"] for row in summaries}
        if len(sources) != len(documents) or len(outputs) != len(summaries):
            raise ValueError("Duplicate source or summary document IDs")

        if common_ids is not None and set(sources) != common_ids:
            raise ValueError("Selected runs do not cover the same document set")

        common_ids = set(sources)
        selected.append((planned[run_id], result, sources, outputs))

    identifiers = sorted(common_ids)
    if document_ids is not None:
        if not document_ids or len(document_ids) != len(set(document_ids)):
            raise ValueError("Select unique document IDs")
        identifiers = document_ids
    else:
        if sample_count > len(identifiers):
            raise ValueError("Requested sample exceeds the saved workload")
        random.Random(seed).shuffle(identifiers)
        identifiers = identifiers[:sample_count]

    cases, source_hashes = [], {}
    for run, result, sources, outputs in selected:
        for identifier in identifiers:
            if identifier not in sources or identifier not in outputs:
                raise ValueError(f"Missing selected document: {identifier}")

            document, summary = sources[identifier], outputs[identifier]
            source_hash = text_sha256(document["text"])
            reference_hash = text_sha256(document["reference_summary"])
            identity = (source_hash, reference_hash)
            if identifier in source_hashes and source_hashes[identifier] != identity:
                raise ValueError(f"Paired source/reference content differs: {identifier}")

            if not document["text"].strip() or not summary.strip():
                raise ValueError(f"Empty source or summary: {identifier}")

            source_hashes[identifier] = identity
            summary_hash = text_sha256(summary)
            cases.append(
                dict(
                    run_id=run["run_id"],
                    condition_id=run["condition_id"],
                    repetition=run["repetition"],
                    result=str(result),
                    document_id=identifier,
                    source=document["text"],
                    summary=summary,
                    source_sha256=source_hash,
                    reference_sha256=reference_hash,
                    summary_sha256=summary_hash,
                    score_key=text_sha256(source_hash + "/" + summary_hash),
                )
            )

    _verify_files(files)
    return dict(
        format_version=1,
        campaign_id=plan["campaign_id"],
        campaign=str(campaign),
        selection=dict(
            method="explicit_targeted_ids" if document_ids else "seeded_random_sample",
            document_ids=identifiers,
            seed=None if document_ids else seed,
            run_ids=run_ids,
        ),
        input_files=files,
        cases=cases,
        interpretation="Feasibility sample; automated scores do not certify factual accuracy or coverage of important content.",
    )


def score_pilot(inputs: Path, output: Path, backend_factory) -> dict:
    """Score frozen inputs and retain failures, truncation and every membership.

    The backend is loaded only here, so preparation and fixture tests need no
    model dependencies. Partial JSONL records survive interruption. No original
    campaign file, quality decision or experiment timing is written.
    """
    inputs, output = inputs.resolve(), output.resolve()
    content = inputs.read_bytes()
    inputs_sha256 = digest(content)
    request = json.loads(content)
    if request.get("format_version") != 1 or not request.get("cases"):
        raise ValueError("Prepared pilot must contain source/summary cases")

    campaign = Path(request["campaign"]).resolve()
    if output.exists() or output.is_relative_to(campaign):
        raise ValueError("Use a new scoring directory outside the original campaign")

    for case in request["cases"]:
        if (
            text_sha256(case["source"]) != case["source_sha256"]
            or text_sha256(case["summary"]) != case["summary_sha256"]
            or case["score_key"]
            != text_sha256(case["source_sha256"] + "/" + case["summary_sha256"])
        ):
            raise ValueError("Prepared source or summary content changed")

    _verify_files(request["input_files"])
    output.mkdir(parents=True)
    _write_json(
        output / "request.json",
        dict(inputs=str(inputs), inputs_sha256=inputs_sha256),
    )
    records, setup_error, backend_metadata = {}, None, None
    try:
        backend = backend_factory()
        backend_metadata = backend.metadata()
        _write_json(output / "backend.json", backend_metadata)
    except (Exception, SystemExit) as error:
        setup_error = dict(type=type(error).__name__, message=str(error))

    if setup_error is None:
        with (output / "scores.jsonl").open("x") as stream:
            for case in request["cases"]:
                key = case["score_key"]
                if key in records:
                    continue

                started = time.monotonic()
                try:
                    evaluation = backend.score(case["source"], case["summary"])
                    score = evaluation["score"]
                    if isinstance(score, bool) or not math.isfinite(score):
                        raise ValueError("Evaluator returned a nonfinite score")

                    record = dict(score_key=key, status="scored", **evaluation)
                except (Exception, SystemExit) as error:
                    record = dict(
                        score_key=key,
                        status="failed",
                        error=dict(type=type(error).__name__, message=str(error)),
                        audit=getattr(backend, "last_audit", None),
                    )

                record["elapsed_seconds"] = time.monotonic() - started
                records[key] = record
                stream.write(json.dumps(record, allow_nan=False) + "\n")
                stream.flush()

    _verify_files({str(inputs): inputs_sha256, **request["input_files"]})
    memberships = []
    for case in request["cases"]:
        memberships.append(
            {key: value for key, value in case.items() if key not in {"source", "summary"}}
        )

    conditions = []
    for condition in sorted({row["condition_id"] for row in memberships}):
        members = [row for row in memberships if row["condition_id"] == condition]
        successful = [
            records[row["score_key"]]["score"]
            for row in members
            if records.get(row["score_key"], {}).get("status") == "scored"
        ]
        conditions.append(
            dict(
                condition_id=condition,
                requested_pairs=len(members),
                scored_pairs=len(successful),
                truncated_pairs=sum(
                    records.get(row["score_key"], {}).get("has_truncation", False)
                    for row in members
                ),
                mean_score=statistics.mean(successful)
                if len(successful) == len(members)
                else None,
            )
        )

    complete = setup_error is None and all(
        record["status"] == "scored" for record in records.values()
    )
    report = dict(
        format_version=1,
        metric="LongDocFACTScore/BARTScore",
        campaign_id=request["campaign_id"],
        selection=request["selection"],
        input_files=request["input_files"],
        inputs_sha256=inputs_sha256,
        backend=backend_metadata,
        setup_error=setup_error,
        complete=complete,
        requested_pairs=len(memberships),
        unique_documents=len({row["document_id"] for row in memberships}),
        unique_outputs=len({row["score_key"] for row in memberships}),
        scored_unique_outputs=sum(row["status"] == "scored" for row in records.values()),
        failed_unique_outputs=sum(row["status"] == "failed" for row in records.values()),
        truncated_unique_outputs=sum(
            row.get("has_truncation", False) for row in records.values()
        ),
        conditions=conditions,
        memberships=memberships,
        interpretation="Higher (less negative) scores indicate greater model-estimated source consistency. Scores are not probabilities or factual-error rates. Completion is scoring coverage, not a quality pass.",
    )
    _write_json(output / "report.json", report)
    return report
