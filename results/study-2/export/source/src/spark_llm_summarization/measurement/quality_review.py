"""Prepare source-grounded, blinded review packets from accepted local outputs."""

from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path

from ..artifacts import file_sha256
from .nebula_comparison import frozen_cohort, match_cohorts
from .quality import saved_quality_inputs


ROOT = Path(__file__).resolve().parents[3]


def _read(path: Path):
    return json.loads(path.read_text())


def _write(path: Path, value) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x") as stream:
        stream.write(json.dumps(value, indent=2, ensure_ascii=False) + "\n")


def _rank(seed: int, purpose: str, identifier: str) -> str:
    return hashlib.sha256(f"{seed}/{purpose}/{identifier}".encode()).hexdigest()


def sample_reports(documents: list[dict], protocol: dict) -> dict:
    """Sample only from source lengths and IDs, retaining stratum denominators."""
    identifiers = [row["document_id"] for row in documents]
    if len(identifiers) != len(set(identifiers)):
        raise ValueError("Duplicate report IDs in the sampling frame")

    if any(type(row["source_token_count"]) is not int for row in documents):
        raise ValueError("Source lengths must be integer token counts")

    ordered = sorted(
        documents, key=lambda row: (row["source_token_count"], row["document_id"])
    )
    count = protocol["source_length_strata"]
    per_stratum = protocol["reports_per_stratum"]
    second_count = protocol["second_review_reports_per_stratum"]
    if count <= 0 or not 0 < second_count <= per_stratum:
        raise ValueError("Invalid stratum or second-review sample size")

    strata, selected = [], []
    for index in range(count):
        population = ordered[
            len(ordered) * index // count : len(ordered) * (index + 1) // count
        ]
        if len(population) < per_stratum:
            raise ValueError("Insufficient reports in a source-length stratum")

        ranked = sorted(
            population,
            key=lambda row: _rank(protocol["seed"], "sample", row["document_id"]),
        )[:per_stratum]
        second = sorted(
            ranked,
            key=lambda row: _rank(
                protocol["seed"], "double-review", row["document_id"]
            ),
        )[:second_count]
        second_ids = {row["document_id"] for row in second}
        name = f"length-{index + 1}"
        strata.append(
            dict(
                id=name,
                population_count=len(population),
                population_weight=len(population) / len(ordered),
                minimum_tokens=population[0]["source_token_count"],
                maximum_tokens=population[-1]["source_token_count"],
                sampled_reports=per_stratum,
                second_review_reports=second_count,
            )
        )
        for row in sorted(ranked, key=lambda row: row["document_id"]):
            selected.append(
                dict(
                    row,
                    stratum=name,
                    second_review=row["document_id"] in second_ids,
                )
            )

    for index, row in enumerate(selected, start=1):
        row["report_id"] = f"R{index:03d}"

    return dict(population_reports=len(ordered), strata=strata, reports=selected)


def _checked(path: Path, expected: dict, used: dict) -> None:
    name = str(path.resolve())
    if name not in expected or file_sha256(path) != expected[name]:
        raise ValueError(f"Input differs from the retained comparison: {path}")
    used[name] = expected[name]


def _summary_map(records: list[dict], identifiers: set[str]) -> dict:
    summaries = {row["document_id"]: row["summary"] for row in records}
    if len(summaries) != len(records) or set(summaries) != identifiers:
        raise ValueError("Saved summaries have duplicate or missing reports")
    if any(
        not isinstance(text, str) or not text.strip() for text in summaries.values()
    ):
        raise ValueError("Saved summary text is empty or invalid")
    return summaries


def _load_cell(cohort, comparison, model, condition, sample, protocol, used):
    expected_documents = cohort["conditions"][condition]["documents"]
    identifiers = {row["document_id"] for row in expected_documents}
    selected = {row["document_id"] for row in sample["reports"]}
    representative = None
    documents = None
    attempts = []
    for repetition in protocol["verified_repetitions"]:
        matches = [
            row
            for row in comparison["runs"]
            if (row["model"], row["condition_id"], row["repetition"])
            == (model, condition, repetition)
        ]
        if len(matches) != 1:
            raise ValueError("A model/shape/repetition lacks one accepted run")

        row = matches[0]
        attempt = row["attempt"]
        if Path(attempt).name != attempt or not attempt.startswith("attempt-"):
            raise ValueError("Unsafe attempt path in the retained comparison")

        result = cohort["campaign"] / "attempts" / row["run_id"] / attempt / "result"
        for name in ["accepted.json", "input-manifest.json", "summaries.json"]:
            _checked(result / name, comparison["input_sha256"], used)

        accepted = _read(result / "accepted.json")
        if accepted.get("success") is not True:
            raise ValueError("Only accepted successful outputs can enter review")

        if _read(result / "input-manifest.json")["documents"] != expected_documents:
            raise ValueError("Accepted outputs do not match the frozen reports")

        summaries = _summary_map(_read(result / "summaries.json"), identifiers)
        hashes = {
            identifier: hashlib.sha256(text.encode()).hexdigest()
            for identifier, text in summaries.items()
        }
        if hashes != accepted["summaries"]:
            raise ValueError("Summary text differs from the accepted result")

        chosen = {identifier: summaries[identifier] for identifier in selected}
        if representative is not None and representative != chosen:
            raise ValueError("Timing repetitions contain different selected summaries")
        representative = chosen
        attempts.append(dict(run_id=row["run_id"], result=str(result.resolve())))

        if repetition == protocol["representative_repetition"]:
            _checked(result / "corpus.json", comparison["input_sha256"], used)
            corpus, _ = saved_quality_inputs(result)
            documents = {
                row["document_id"]: row
                for row in corpus
                if row["document_id"] in selected
            }

    if documents is None or representative is None:
        raise ValueError("The representative repetition was not verified")

    return dict(summaries=representative, documents=documents, attempts=attempts)


def _make_packets(sample, protocol, cells, review_id):
    reports = {}
    cases, key = [], {}
    second_ids = {row["report_id"] for row in sample["reports"] if row["second_review"]}
    for row in sample["reports"]:
        identifier, report_id = row["document_id"], row["report_id"]
        texts = [cell["documents"][identifier] for cell in cells.values()]
        if any(text != texts[0] for text in texts):
            raise ValueError("Cross-model/shape source and reference text differ")

        reports[report_id] = dict(
            text=texts[0]["text"], reference=texts[0]["reference_summary"]
        )
        for (model, condition), cell in cells.items():
            case_id = (
                "C"
                + _rank(protocol["seed"], "case", f"{model}/{condition}/{identifier}")[
                    :16
                ]
            )
            if case_id in key:
                raise ValueError("Masked case identifier collision")

            summary = cell["summaries"][identifier]
            cases.append(dict(case_id=case_id, report_id=report_id, summary=summary))
            key[case_id] = dict(
                model=model,
                condition=condition,
                document_id=identifier,
                report_id=report_id,
                stratum=row["stratum"],
                second_review=row["second_review"],
                summary_sha256=hashlib.sha256(summary.encode()).hexdigest(),
                verified_attempts=cell["attempts"],
            )

    packets = {}
    for role in ["reviewer-a", "reviewer-b"]:
        subset = cases
        if role == "reviewer-b":
            subset = [case for case in cases if case["report_id"] in second_ids]
        ordered = sorted(
            subset,
            key=lambda case: _rank(protocol["seed"], role, case["case_id"]),
        )
        needed = {case["report_id"] for case in ordered}
        packets[role] = dict(
            review_id=review_id,
            role=role,
            rubric=protocol["rubric"],
            reports={name: reports[name] for name in sorted(needed)},
            cases=ordered,
        )

    sources = dict(review_id=review_id, role="source-anchors", reports=reports)
    return packets, sources, key


def _render_packet(packet: dict, template: Path) -> str:
    payload = json.dumps(packet, ensure_ascii=False).replace("<", "\\u003c")
    return template.read_text().replace("__PACKET_JSON__", payload)


def prepare_quality_review(
    comparison_path: Path,
    small_study: Path,
    large_study: Path,
    output: Path,
    *,
    protocol_path: Path = ROOT / "configs/experiments/nebula/model-quality-review.json",
) -> dict:
    """Freeze selection before reading outputs, then export unscored local packets."""
    output = output.resolve()
    if output.exists():
        raise ValueError("Review output already exists; choose a new directory")

    protocol = _read(protocol_path)
    comparison = _read(comparison_path)
    cohort_protocol_path = protocol_path.parent / protocol["comparison_protocol"]
    cohort_protocol = _read(cohort_protocol_path)
    if (
        comparison["state"] != "comparison_ready"
        or comparison["accepted_timings"] != 66
    ):
        raise ValueError("A completed two-model comparison is required")

    used = {str(comparison_path.resolve()): file_sha256(comparison_path)}
    _checked(cohort_protocol_path, comparison["input_sha256"], used)
    cohorts = {}
    for model, study in zip(protocol["models"], [small_study, large_study]):
        campaign = study / "input-shape"
        for directory in [study, campaign]:
            status_path = directory / "status.json"
            if status_path.is_file() and _read(status_path).get("state") == "running":
                raise ValueError("Use a completed local copy, not a running study")

        cohorts[model] = frozen_cohort(
            study, cohort_protocol["models"][model], cohort_protocol, used
        )
    match_cohorts(cohorts["1.5B"], cohorts["7B"])

    frame = cohorts["1.5B"]["conditions"][protocol["conditions"][0]]["documents"]
    sample = sample_reports(frame, protocol)
    frozen_protocol = dict(protocol, frozen_utc=datetime.now(timezone.utc).isoformat())
    output.mkdir(parents=True)
    _write(output / "protocol.json", frozen_protocol)
    _write(output / "private/sample.json", sample)
    review_id = (
        file_sha256(output / "protocol.json")[:16]
        + file_sha256(output / "private/sample.json")[:16]
    )
    _write(
        output / "freeze-receipt.json",
        dict(
            review_id=review_id,
            protocol_sha256=file_sha256(output / "protocol.json"),
            sample_sha256=file_sha256(output / "private/sample.json"),
            summary_text_loaded=False,
        ),
    )

    try:
        cells = {}
        for model, cohort in cohorts.items():
            for condition in protocol["conditions"]:
                cells[model, condition] = _load_cell(
                    cohort, comparison, model, condition, sample, protocol, used
                )

        packets, sources, key = _make_packets(sample, protocol, cells, review_id)
        _write(output / "private/answer-key.json", key)
        _write(output / "private/input-hashes.json", used)
        template = Path(__file__).with_name("quality_review.html")
        for role, packet in dict(packets, **{"source-anchors": sources}).items():
            _write(output / role / "packet.json", packet)
            (output / role / "index.html").write_text(_render_packet(packet, template))

        summary = dict(
            state="prepared_unscored",
            review_id=review_id,
            reports=len(sample["reports"]),
            primary_cases=len(packets["reviewer-a"]["cases"]),
            second_review_reports=sum(
                row["second_review"] for row in sample["reports"]
            ),
            second_review_cases=len(packets["reviewer-b"]["cases"]),
            distinct_report_summary_pairs=len(
                {(row["document_id"], row["summary_sha256"]) for row in key.values()}
            ),
            strata=sample["strata"],
            ratings_completed=0,
            source_anchors_completed=0,
            accepted_inputs_unchanged=True,
            server_access=False,
            new_inference=False,
            input_files_verified=len(used),
        )
        for path, expected in used.items():
            if file_sha256(Path(path)) != expected:
                raise ValueError(f"An input changed during export: {path}")

        _write(output / "status.json", summary)
        source_files = [Path(__file__), template, protocol_path]
        provenance = dict(
            input_sha256=used,
            implementation_sha256={
                str(path): file_sha256(path) for path in source_files
            },
            output_sha256={
                str(path.relative_to(output)): file_sha256(path)
                for path in sorted(output.rglob("*"))
                if path.is_file()
            },
        )
        _write(output / "provenance.json", provenance)
        return summary
    except Exception as error:
        _write(
            output / "failure.json", dict(state="failed_preparation", error=str(error))
        )
        raise
