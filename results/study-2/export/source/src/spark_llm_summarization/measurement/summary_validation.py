"""Read-only quality checks on stopped campaign copies; never rescore in place."""

from contextlib import contextmanager
from copy import deepcopy
import csv
import fcntl
from importlib import metadata
import json
import math
from pathlib import Path
import platform
import re
import shutil
import tempfile

from spark_llm_summarization.artifacts import (
    digest,
    file_sha256,
    json_bytes,
    read_json,
    save_source_snapshot,
    write_new,
)
from spark_llm_summarization.experiments.analysis import summarize_campaign
from spark_llm_summarization.experiments.bundles import result_file_signatures
from spark_llm_summarization.experiments.comparisons import validate_comparisons
from spark_llm_summarization.experiments.runner import load_campaign
from spark_llm_summarization.measurement.metrics import describe
from spark_llm_summarization.measurement.quality import saved_quality_inputs


METRICS = ("rouge1", "rouge2", "rougeL")
SCORES = ("precision", "recall", "fmeasure")
ROOT = Path(__file__).resolve().parents[3]


@contextmanager
def _stopped_copy(campaign):
    for directory in (campaign, campaign.parent):
        status = directory / "status.json"

        if status.exists() and read_json(status).get("state") == "running":
            raise ValueError("Use a stopped local copy, not a running study")

    lock = campaign / ".runner.lock"

    if not lock.exists():
        yield
        return

    with lock.open("rb") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError("Another runner is using this campaign") from None

        try:
            yield
        finally:
            fcntl.flock(stream, fcntl.LOCK_UN)


def _input_hashes(campaign):
    return {
        name: file_sha256(campaign / name)
        for name in result_file_signatures(campaign)
    }


def _by_document(records, label):
    identifiers = [row["document_id"] for row in records]

    if not identifiers or len(identifiers) != len(set(identifiers)):
        raise ValueError(f"Empty or duplicate document IDs in {label}")

    return dict(zip(identifiers, records))


def _checked_scores(scores):
    if any(
        type(value) not in (int, float)
        or not math.isfinite(value)
        or not 0 <= value <= 1
        for value in scores.values()
    ) or set(scores) != set(SCORES):
        raise ValueError("Missing, nonfinite or out-of-range ROUGE score")

    return scores


def _score_run(campaign, run, scorer, cache):
    result = campaign / run["result"]
    manifest = _by_document(
        read_json(result / "input-manifest.json")["documents"], "manifest"
    )
    documents = _by_document(read_json(result / "corpus.json"), "saved corpus")
    summaries = _by_document(read_json(result / "summaries.json"), "saved summaries")
    legacy = _by_document(
        read_json(result / "quality.json")["per_document"], "ROUGE-L"
    )

    if any(set(rows) != set(manifest) for rows in (documents, summaries, legacy)):
        raise ValueError("Quality inputs do not cover every document exactly once")

    saved_quality_inputs(result)
    records = []

    for identifier in sorted(documents):
        document, summary = documents[identifier], summaries[identifier]["summary"]

        if not summary.strip() or not document["reference_summary"].strip():
            raise ValueError(f"Empty summary or reference: {identifier}")

        source_hash = manifest[identifier]["text_sha256"]
        reference_hash = digest(document["reference_summary"].encode())
        summary_hash = digest(summary.encode())
        key = (source_hash, reference_hash, summary_hash)

        if key not in cache:
            measured = scorer.score(document["reference_summary"], summary)
            cache[key] = {
                name: _checked_scores(dict(zip(SCORES, measured[name])))
                for name in ("rouge1", "rouge2")
            }

        scores = dict(cache[key])
        scores["rougeL"] = _checked_scores(
            {name: legacy[identifier][name] for name in SCORES}
        )
        records.append(
            dict(
                document_id=identifier,
                source_sha256=source_hash,
                reference_sha256=reference_hash,
                summary_sha256=summary_hash,
                source_tokens=manifest[identifier]["source_token_count"],
                summary_characters=len(summary),
                scores=scores,
            )
        )

    return dict(
        run_id=run["run_id"],
        condition_id=run["condition_id"],
        repetition=run["repetition"],
        result=run["result"],
        document_count=len(records),
        work=run["work"],
        mean={
            metric: {
                score: sum(row["scores"][metric][score] for row in records)
                / len(records)
                for score in SCORES
            }
            for metric in METRICS
        },
        per_document=records,
    )


def _default_pairs(report):
    pairs = []

    for group in report["policy_comparisons"]:
        pairs.extend(
            (row["equal_count_run"], row["token_balanced_run"])
            for row in group["repetitions"]
        )

    for group in report["strong_scaling"]:
        pairs.extend(
            (row["baseline_run"], row["run_id"])
            for row in group["repetitions"]
            if row["baseline_run"] != row["run_id"]
        )

    for group in report.get("execution_policy_comparisons", []):
        pairs.extend(
            (row["baseline"]["run_id"], row["candidate"]["run_id"])
            for row in group["repetitions"]
        )

    for group in report.get("input_volume", []) + report.get("scalar_chunk_size", []):
        for contrast in group["contrasts"]:
            pairs.extend(
                (row["baseline"]["run_id"], row["candidate"]["run_id"])
                for row in contrast["repetitions"]
            )

    return pairs


def _compare_runs(baseline, candidate, plan):
    if baseline["run_id"] == candidate["run_id"]:
        raise ValueError("A comparison needs two different runs")

    if baseline["repetition"] != candidate["repetition"]:
        raise ValueError("Compare runs from the same paired repetition")

    conditions = {row["id"]: row for row in plan["conditions"]}
    a, b = (conditions[row["condition_id"]] for row in (baseline, candidate))
    declared = any(
        {a["id"], b["id"]} <= set(group["conditions"])
        for group in plan.get("comparisons", [])
    )

    if not declared and not any(
        a[key] == b[key] for key in ("pair_key", "scaling_key")
    ):
        raise ValueError("Runs do not belong to a frozen matched comparison")

    return _compare_document_outputs(baseline, candidate)


def _compare_document_outputs(baseline, candidate):
    before = _by_document(baseline["per_document"], "baseline")
    after = _by_document(candidate["per_document"], "candidate")

    if set(before) != set(after):
        raise ValueError("Paired runs have different document sets")

    rows = []
    for identifier, left in before.items():
        right = after[identifier]

        if any(
            left[key] != right[key]
            for key in ("source_sha256", "reference_sha256")
        ):
            raise ValueError(f"Paired source/reference content differs: {identifier}")

        length_difference = right["summary_characters"] - left["summary_characters"]
        rows.append(
            dict(
                document_id=identifier,
                output_identical=left["summary_sha256"] == right["summary_sha256"],
                summary_characters_difference=length_difference,
                f1_difference={
                    name: right["scores"][name]["fmeasure"]
                    - left["scores"][name]["fmeasure"]
                    for name in METRICS
                },
            )
        )

    changed = sum(not row["output_identical"] for row in rows)

    return dict(
        baseline_run=baseline["run_id"],
        candidate_run=candidate["run_id"],
        repetition=candidate["repetition"],
        output_preservation="identical_text" if changed == 0 else "changed_text",
        changed_documents=changed,
        document_count=len(rows),
        f1_differences={
            metric: describe([row["f1_difference"][metric] for row in rows])
            for metric in METRICS
        },
        work_difference={
            key: candidate["work"].get(key, 0) - baseline["work"].get(key, 0)
            for key in (
                "generated_tokens", "chunk_calls", "merge_calls",
                "eos_calls", "cap_hit_calls",
            )
        },
        per_document=rows,
    )


def read_requirements(path, plan):
    """Validate a campaign-bound comparison declaration and retain its bytes."""
    content = Path(path).read_bytes()
    requirements = json.loads(content)
    fields = {"format_version", "name", "campaign_id", "policy", "comparisons"}
    from spark_llm_summarization.experiments.admission_window import HISTORICAL_POLICY

    policy = HISTORICAL_POLICY if "historical_baseline" in plan else "identical_summary_text"

    if (
        not isinstance(requirements, dict)
        or set(requirements) != fields
        or type(requirements["format_version"]) is not int
        or requirements["format_version"] != 1
        or requirements["campaign_id"] != plan["campaign_id"]
        or requirements["policy"] != policy
        or not isinstance(requirements["name"], str)
        or not re.fullmatch(r"[a-z][a-z0-9_-]{0,63}", requirements["name"])
    ):
        raise ValueError("Declare a named output comparison for this campaign's policy")

    pairs = requirements["comparisons"]

    if not isinstance(pairs, list) or not pairs or any(
        not isinstance(pair, list)
        or len(pair) != 2
        or any(not isinstance(identifier, str) or not identifier for identifier in pair)
        or pair[0] == pair[1]
        for pair in pairs
    ):
        raise ValueError("Requirements need a nonempty list of comparison pairs")

    if len({frozenset(pair) for pair in pairs}) != len(pairs):
        raise ValueError("Duplicate required comparison")

    return requirements, content


def _matching_controls(baseline, candidate, plan, read):
    conditions = {row["id"]: row for row in plan["conditions"]}
    a, b = (conditions[row["condition_id"]] for row in (baseline, candidate))
    shared_key = next(
        (
            key for key in ("pair_key", "scaling_key")
            if a.get(key) and a[key] == b.get(key)
        ),
        None,
    )

    if shared_key:
        controls = [deepcopy(read(condition["config"])) for condition in (a, b)]
        treatment = "partition_policy" if shared_key == "pair_key" else "gpu_workers"

        for config in controls:
            config["execution"].setdefault("scheduling_mode", "document_owned")
            config["model"].setdefault("weight_format", "fp16")
            del config["execution"][treatment]

            if treatment == "partition_policy":
                config.pop("compute_cost", None)

        if controls[0] != controls[1]:
            raise ValueError("Required comparison changes fixed summarization controls")

        return shared_key

    for group in plan.get("comparisons", []):
        if {a["id"], b["id"]} <= set(group["conditions"]):
            validate_comparisons([group], plan["conditions"], read)
            return "declared_comparison:" + group["id"]

    raise ValueError("Required runs do not belong to a frozen matched comparison")


def _acceptance_decisions(requirements, plan, validation, report, read):
    """Decide only the named pairs, with no metric margin for changed text."""
    states = {row["run_id"]: row["state"] for row in validation["runs"]}
    runs = {row["run_id"]: row for row in report["runs"]}
    compared = {
        (row["baseline_run"], row["candidate_run"]): row
        for row in report["comparisons"]
    }
    decisions = []
    historical = "historical_baseline" in plan
    if historical:
        from spark_llm_summarization.experiments.admission_window import (
            historical_streaming_reference,
        )

        archive = historical_streaming_reference(plan, read)
        reference = archive["reference_output"]
        reference_id = reference["run_id"]
        expected = [[reference_id, row["run_id"]] for row in plan["order"]]
        if requirements["comparisons"] != expected:
            raise ValueError("Historical output comparisons differ from the frozen plan")

        runs[reference_id] = reference
        states[reference_id] = "success"
        report["historical_reference"] = dict(
            campaign_id=archive["campaign_id"], run_id=reference_id
        )

    for baseline, candidate in requirements["comparisons"]:
        decision = dict(
            baseline_run=baseline,
            candidate_run=candidate,
            baseline_state=states.get(baseline, "unknown"),
            candidate_state=states.get(candidate, "unknown"),
            structural_validation="fail",
            relative_output_preservation="not_assessed",
            status="fail",
        )
        decisions.append(decision)

        if baseline not in runs or candidate not in runs:
            decision["reason"] = "Both required partners must have accepted evidence"
            continue

        try:
            if historical:
                basis = "frozen_historical_reference"
                pair = _compare_document_outputs(runs[baseline], runs[candidate])
            else:
                basis = _matching_controls(runs[baseline], runs[candidate], plan, read)
                pair = _compare_runs(runs[baseline], runs[candidate], plan)
        except (ValueError, KeyError, TypeError) as exc:
            decision["reason"] = str(exc)
            continue

        decision.update(
            structural_validation="pass",
            controls_basis=basis,
            changed_documents=pair["changed_documents"],
            document_count=pair["document_count"],
        )
        compared[baseline, candidate] = pair

        if pair["changed_documents"] == 0:
            decision.update(
                relative_output_preservation="pass",
                status="pass",
                reason="Every matched document has identical summary text",
            )
        else:
            decision.update(
                relative_output_preservation="inconclusive",
                status="inconclusive",
                reason="No acceptance rule is defined for changed summary text",
            )

    structural = "fail" if any(
        row["structural_validation"] == "fail" for row in decisions
    ) else "pass"
    relative = "pass"

    if any(row["relative_output_preservation"] != "pass" for row in decisions):
        relative = "inconclusive"

    assessed = sum(row["structural_validation"] == "pass" for row in decisions)

    if not assessed:
        relative = "not_assessed"

    status = "fail" if structural == "fail" else relative
    report["comparisons"] = list(compared.values())

    return dict(
        name=requirements["name"],
        policy=requirements["policy"],
        status=status,
        structural_validation=structural,
        relative_output_preservation=relative,
        required_comparisons=len(decisions),
        assessed_comparisons=assessed,
        comparisons=decisions,
        claim=(
            "Relative output preservation for the named pairs only; "
            "not factual accuracy or campaign completion"
        ),
    )


def _write_outputs(directory, report):
    write_new(directory / "quality-report.json", report)
    csv_path = directory / "documents.csv"
    with csv_path.open("x", newline="", encoding="utf-8") as stream:
        fields = ["run_id", "document_id", "source_tokens", "summary_characters"]
        fields += [f"{metric}_{score}" for metric in METRICS for score in SCORES]
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()

        for run in report["runs"]:
            for document in run["per_document"]:
                row = {name: document[name] for name in fields[1:4]}
                row["run_id"] = run["run_id"]
                row.update(
                    {
                        f"{metric}_{score}": document["scores"][metric][score]
                        for metric in METRICS for score in SCORES
                    }
                )
                writer.writerow(row)

    lines = [
        "# Offline summary validation",
        "",
        f"Campaign: `{report['campaign_id']}` ({report['purpose']}).",
        f"Assessed {len(report['runs'])} of {report['planned_runs']} planned runs. "
        f"Campaign complete: {str(report['campaign_complete']).lower()}.",
        "",
        "Only revalidated successful, nonexcluded attempts are scored. "
        "Other run states are retained in the JSON report.",
        "",
        "ROUGE uses Porter stemming and document-macro means. "
        "Differences are candidate minus baseline; ranges describe document "
        "differences, not confidence intervals. Identical text establishes relative "
        "output preservation. ROUGE differences do not establish factual accuracy "
        "or a quality pass threshold.",
        "",
        "| Baseline | Candidate | Changed documents | ROUGE-1 F1 difference | ROUGE-2 | ROUGE-L |",
        "|---|---|---:|---:|---:|---:|",
    ]

    for pair in report["comparisons"]:
        differences = [
            f"{pair['f1_differences'][metric]['mean']:+.6f}" for metric in METRICS
        ]
        values = " | ".join(differences)
        lines.append(
            f"| {pair['baseline_run']} | {pair['candidate_run']} | "
            f"{pair['changed_documents']}/{pair['document_count']} | {values} |"
        )

    if "acceptance" in report:
        acceptance = report["acceptance"]
        lines.extend([
            "",
            "## Required output-preservation check",
            "",
            f"Check `{acceptance['name']}`: **{acceptance['status']}**.",
            f"Assessed {acceptance['assessed_comparisons']} of "
            f"{acceptance['required_comparisons']} required comparisons.",
            acceptance["claim"] + ".",
            "",
            "| Baseline | Candidate | Structure | Relative output | Decision | Reason |",
            "|---|---|---|---|---|---|",
        ])

        for decision in acceptance["comparisons"]:
            values = [
                str(decision[key]).replace("|", r"\|").replace("\n", " ")
                for key in (
                    "baseline_run", "candidate_run", "structural_validation",
                    "relative_output_preservation", "status", "reason",
                )
            ]
            lines.append("| " + " | ".join(values) + " |")

    (directory / "quality-report.md").write_text(
        "\n".join(lines) + "\n", encoding="utf-8"
    )


def _save_evaluator(directory):
    save_source_snapshot(directory)
    hashes = read_json(directory / "source-hashes.json")

    for name in (
        "scripts/validate_summaries.py", "pyproject.toml", "uv.lock", ".python-version"
    ):
        source = ROOT / name
        target = directory / "source" / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(source.read_bytes())
        hashes[name] = file_sha256(target)

    (directory / "source-hashes.json").write_bytes(json_bytes(hashes))


def validate_summaries(
    campaign: Path, output: Path, *, comparisons=(), requirements: Path | None = None
) -> dict:
    """Validate accepted runs and publish extra metrics outside an unchanged copy.

    Pending, failed and excluded runs remain unscored. Explicit comparison pairs
    must select successful runs from a declared matched, same-repetition study.
    No model is loaded, no downloads occur, and existing quality records are kept.
    Optional requirements name exact pairs for a separate preservation decision;
    returning a report alone does not mean that decision passed.
    """
    from rouge_score.rouge_scorer import RougeScorer

    campaign, output = Path(campaign).resolve(), Path(output).absolute()

    if output.exists() or output.is_symlink():
        raise FileExistsError("Quality output must be a new directory")

    if output.resolve().is_relative_to(campaign):
        raise ValueError("Write quality results outside the retained campaign")

    if metadata.version("rouge-score") != "0.1.2":
        raise ValueError("ROUGE implementation differs from the pinned metric")

    with _stopped_copy(campaign):
        inputs = _input_hashes(campaign)
        plan = load_campaign(campaign)
        required, requirement_bytes = (
            read_requirements(requirements, plan) if requirements is not None
            else (None, None)
        )

        for name in ("conditions", "order"):
            key = "id" if name == "conditions" else "run_id"
            identifiers = [row[key] for row in plan[name]]

            if len(identifiers) != len(set(identifiers)):
                raise ValueError(f"Duplicate identifiers in campaign {name}")

        validation = summarize_campaign(campaign)

        if any(row["state"] == "invalid" for row in validation["runs"]):
            raise ValueError("Campaign contains invalid accepted evidence")

        scorer = RougeScorer(["rouge1", "rouge2"], use_stemmer=True)
        cache = {}
        runs = {
            run["run_id"]: _score_run(campaign, run, scorer, cache)
            for run in validation["runs"] if run["state"] == "success"
        }

        if not runs and required is None:
            raise ValueError("Campaign has no completed, accepted runs to assess")

        pairs = _default_pairs(validation) + [tuple(pair) for pair in comparisons]

        if any(len(pair) != 2 for pair in pairs):
            raise ValueError("Each comparison needs a baseline and candidate run")

        pairs = list(dict.fromkeys(pairs))

        if any(identifier not in runs for pair in pairs for identifier in pair):
            raise ValueError(
                "A requested comparison includes an unaccepted or unknown run"
            )

        report = dict(
            format_version=1,
            kind="offline_summary_validation",
            campaign_id=plan["campaign_id"],
            purpose=plan["purpose"],
            campaign_complete=validation["complete"],
            planned_runs=len(plan["order"]),
            run_states=validation["run_states"],
            unscored_runs=[
                row for row in validation["runs"] if row["state"] != "success"
            ],
            attempts=validation["attempts"],
            structural_validation="existing_campaign_trace_and_artifact_checks",
            factual_consistency="not_assessed",
            metrics=dict(
                implementation="rouge-score",
                version=metadata.version("rouge-score"),
                nltk_version=metadata.version("nltk"),
                use_stemmer=True,
                aggregation="document_macro_mean",
                rouge_l="retained_revalidated_rougeL",
                unique_source_reference_summary_triples=len(cache),
            ),
            runs=list(runs.values()),
            comparisons=[_compare_runs(runs[a], runs[b], plan) for a, b in pairs],
        )

        if required is not None:
            report["acceptance"] = _acceptance_decisions(
                required, plan, validation, report,
                lambda name: read_json(campaign / name),
            )
            report["acceptance"]["requirements_sha256"] = digest(requirement_bytes)

        output.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(
            prefix=".summary-validation-", dir=output.parent
        ) as temporary:
            staged = Path(temporary)
            if required is not None:
                (staged / "requirements.json").write_bytes(requirement_bytes)

            _write_outputs(staged, report)
            _save_evaluator(staged)
            outputs = {
                path.relative_to(staged).as_posix(): file_sha256(path)
                for path in staged.rglob("*") if path.is_file()
            }
            write_new(
                staged / "provenance.json",
                dict(
                    format_version=1,
                    campaign_id=plan["campaign_id"],
                    input_files=inputs,
                    python=platform.python_version(),
                    output_files=outputs,
                ),
            )

            if _input_hashes(campaign) != inputs:
                raise ValueError(
                    "Campaign changed during validation; use a stopped copy"
                )

            output.mkdir()
            try:
                for path in staged.iterdir():
                    path.rename(output / path.name)
            except BaseException:
                shutil.rmtree(output)
                raise

    return report
