"""Retain and validate the completed 1,000-report natural-workload study."""

import csv
import json
from pathlib import Path
import shutil
from statistics import fmean

from ..artifacts import file_sha256

DIRECTORY = "evidence/af-natural"
CAMPAIGN_ID = "f072c4787eaccd04933e"
DRAWS = ("af01", "af02", "af03")
PARTITIONS = (3, 12, 48)
POLICIES = ("equal_count", "token_balanced")
METRICS = ("rouge1", "rouge2", "rougeL")
TABLES = ("runs", "workers", "phases", "policy-pairs", "attempts")
INPUT_FILES = tuple(
    f"{DIRECTORY}/{name}"
    for name in ("manifest.json", "quality.json", "document-scores.jsonl", "plan.json")
) + tuple(f"{DIRECTORY}/tables/{name}.csv" for name in TABLES)


def retain_af_evidence(study: Path, analysis: Path, audit: Path, output: Path) -> None:
    """Copy checked publication inputs without changing the audited campaign."""
    campaign = study / "natural-partition"
    exported = analysis / "natural-partition-export"
    quality_directory = analysis / "natural-partition-quality"
    plan = json.loads((campaign / "plan.json").read_text())
    receipt = json.loads(audit.read_text())
    summary = json.loads((exported / "campaign-summary.json").read_text())
    quality = json.loads((quality_directory / "quality-report.json").read_text())
    audited_summary_path = campaign / "reports/summary.json"
    audited_summary = json.loads(audited_summary_path.read_text())

    if (
        receipt["campaign_id"] != CAMPAIGN_ID
        or not receipt["full_validation"]
        or not receipt["local_and_server_reports_identical"]
        or receipt["plan_sha256"] != file_sha256(campaign / "plan.json")
        or receipt["summary_sha256"] != file_sha256(audited_summary_path)
        or summary["run_states"] != {"success": 54}
        or not summary["complete"]
        or not quality["campaign_complete"]
    ):
        raise ValueError("AF retention requires the completed, fully audited campaign")

    audited_runs = {run["run_id"]: run for run in audited_summary["runs"]}
    for run in summary["runs"]:
        original = audited_runs[run["run_id"]]
        if any(run.get(key) != value for key, value in original.items()):
            raise ValueError("AF export differs from the audited run records")

    original_hashes = {}
    exported_input_hashes = json.loads((exported / "provenance.json").read_text())[
        "input_files"
    ]
    for directory in (exported, quality_directory):
        provenance = json.loads((directory / "provenance.json").read_text())
        if provenance["campaign_id"] != CAMPAIGN_ID:
            raise ValueError("AF export and quality campaign identities differ")

        for name, expected in provenance["output_files"].items():
            if file_sha256(directory / name) != expected:
                raise ValueError(f"AF analysis output changed: {directory.name}/{name}")

        for name in ("provenance.json", "source-hashes.json"):
            original_hashes[f"{directory.name}/{name}"] = file_sha256(directory / name)

    output.mkdir(parents=True, exist_ok=False)
    origins = {}

    def copy(source: Path, destination: str) -> None:
        if source.is_relative_to(campaign):
            relative = source.relative_to(campaign).as_posix()
            expected = exported_input_hashes.get(relative)
            if expected is not None and file_sha256(source) != expected:
                raise ValueError(f"AF original input changed: {relative}")

        target = output / destination
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)
        origins[destination] = dict(
            source=source.relative_to(study).as_posix(), sha256=file_sha256(source)
        )

    copy(campaign / "plan.json", "plan.json")
    copy(audit, "audit.json")
    copy(exported / "source-hashes.json", "analysis-source-hashes.json")
    for name in TABLES:
        copy(exported / f"tables/{name}.csv", f"tables/{name}.csv")

    for condition in plan["conditions"]:
        for key in ("config", "manifest"):
            source = campaign / condition[key]
            if condition[key] not in origins:
                copy(source, condition[key])

    copy(campaign / plan["analysis_plan"]["path"], plan["analysis_plan"]["path"])
    copy(quality_directory / "requirements.json", "requirements.json")
    with (exported / "tables/runs.csv").open() as stream:
        runs = list(csv.DictReader(stream))
    for run in runs:
        copy(campaign / run["result"] / "timing.json", f"{run['result']}/timing.json")

    by_condition = {}
    for run in quality["runs"]:
        documents = [
            [record["document_id"], record["summary_sha256"]]
            + [record["scores"][metric]["fmeasure"] for metric in METRICS]
            for record in run["per_document"]
        ]
        previous = by_condition.setdefault(run["condition_id"], documents)
        if previous != documents:
            raise ValueError(
                "AF timing repetitions do not have identical outputs/scores"
            )

    with (output / "document-scores.jsonl").open("w") as stream:
        for condition, documents in sorted(by_condition.items()):
            stream.write(
                json.dumps(dict(condition_id=condition, documents=documents)) + "\n"
            )

    compact = dict(quality)
    compact["runs"] = [
        {key: value for key, value in run.items() if key != "per_document"}
        for run in quality["runs"]
    ]
    compact["comparisons"] = [
        {key: value for key, value in pair.items() if key != "per_document"}
        for pair in quality["comparisons"]
    ]
    compact["document_columns"] = ["document_id", "summary_sha256", *METRICS]
    (output / "quality.json").write_text(json.dumps(compact, indent=2) + "\n")

    bundle = study / "bundles/natural-partition-evaluation-complete.tar.gz"
    original_hashes.update(
        {
            "campaign-summary.json": file_sha256(exported / "campaign-summary.json"),
            "quality-report.json": file_sha256(
                quality_directory / "quality-report.json"
            ),
            "raw_bundle": file_sha256(bundle),
        }
    )
    manifest = dict(
        format_version=1,
        campaign_id=CAMPAIGN_ID,
        original_analysis_sha256=original_hashes,
        raw_bundle_name=bundle.name,
        original_files=origins,
        retained_files={
            path.relative_to(output).as_posix(): file_sha256(path)
            for path in sorted(output.rglob("*"))
            if path.is_file()
        },
    )
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")


def checked_af(root: Path) -> dict:
    """Check 54 timing receipts and all 63 declared comparisons from compact data."""
    directory = root / DIRECTORY
    manifest = json.loads((directory / "manifest.json").read_text())
    for name, expected in manifest["retained_files"].items():
        if file_sha256(directory / name) != expected:
            raise ValueError(f"Changed AF retained evidence: {name}")

    plan = json.loads((directory / "plan.json").read_text())
    quality = json.loads((directory / "quality.json").read_text())
    with (directory / "tables/runs.csv").open() as stream:
        records = list(csv.DictReader(stream))
    numeric = (
        "complete_job_seconds",
        "source_tokens",
        "final_worker_only_seconds",
        "source_tokens_per_second",
        "documents_per_allocated_gpu_hour",
        "mean_chunk_batch_width",
        "work_generated_tokens",
        "rouge_l_f1",
    )
    runs = []
    for record in records:
        run = dict(record)
        run.update({key: float(record[key]) for key in numeric})
        for key in (
            "repetition",
            "partitions",
            "document_count",
            "gpu_workers",
            "chunk_width",
        ):
            run[key] = int(record[key])
        run["draw"] = record["condition_id"].split("-")[0]
        condition = next(
            item for item in plan["conditions"] if item["id"] == run["condition_id"]
        )
        run["config_member"] = condition["config"]
        timing = json.loads((directory / record["result"] / "timing.json").read_text())
        elapsed = (timing["finish_monotonic_ns"] - timing["start_monotonic_ns"]) / 1e9
        if (
            run["state"] != "success"
            or run["document_count"] != 1000
            or run["gpu_workers"] != 3
            or run["chunk_width"] != 4
            or abs(elapsed - run["complete_job_seconds"]) > 1e-8
        ):
            raise ValueError(f"AF timing or controls differ: {run['run_id']}")

        runs.append(run)

    expected = {
        (draw, policy, partitions, repetition)
        for draw in DRAWS
        for policy in POLICIES
        for partitions in PARTITIONS
        for repetition in (1, 2, 3)
    }
    actual = {(r["draw"], r["policy"], r["partitions"], r["repetition"]) for r in runs}
    acceptance = quality["acceptance"]
    planned_ids = {run["run_id"] for run in plan["order"]}
    if (
        plan["campaign_id"] != CAMPAIGN_ID
        or manifest["campaign_id"] != CAMPAIGN_ID
        or len(runs) != 54
        or actual != expected
        or acceptance["required_comparisons"] != 63
        or acceptance["assessed_comparisons"] != 63
        or acceptance["status"] != "inconclusive"
        or {run["run_id"] for run in runs} != planned_ids
    ):
        raise ValueError("AF publication scope changed")

    condition_scores = {}
    for line in (directory / "document-scores.jsonl").read_text().splitlines():
        entry = json.loads(line)
        documents = {row[0]: row[1:] for row in entry["documents"]}
        if len(documents) != 1000 or len(entry["documents"]) != 1000:
            raise ValueError("AF document score IDs are incomplete or duplicated")
        condition_scores[entry["condition_id"]] = documents

    run_index = {run["run_id"]: run for run in runs}
    decisions = {
        (pair["baseline_run"], pair["candidate_run"]): pair
        for pair in acceptance["comparisons"]
    }
    requirements = json.loads((directory / "requirements.json").read_text())
    declared = {tuple(pair) for pair in requirements["comparisons"]}
    observed = {
        (pair["baseline_run"], pair["candidate_run"]) for pair in quality["comparisons"]
    }
    if (
        len(quality["comparisons"]) != 63
        or len(decisions) != 63
        or declared != decisions.keys()
        or observed != declared
    ):
        raise ValueError("AF declared comparisons are missing or duplicated")

    for pair in quality["comparisons"]:
        key = pair["baseline_run"], pair["candidate_run"]
        baseline, candidate = [run_index[run_id] for run_id in key]
        before = condition_scores[baseline["condition_id"]]
        after = condition_scores[candidate["condition_id"]]
        if before.keys() != after.keys():
            raise ValueError("AF paired documents differ")

        changed = sum(before[doc][0] != after[doc][0] for doc in before)
        decision = decisions[key]
        if (
            changed != pair["changed_documents"]
            or decision["structural_validation"] != "pass"
            or decision["status"] != "inconclusive"
        ):
            raise ValueError("AF output-preservation decision differs")

        for index, metric in enumerate(METRICS, 1):
            delta = fmean(after[doc][index] - before[doc][index] for doc in before)
            if abs(delta - pair["f1_differences"][metric]["mean"]) > 1e-12:
                raise ValueError(f"AF paired quality score differs: {key}/{metric}")

    return dict(campaign_id=CAMPAIGN_ID, observations=runs, quality=quality, plan=plan)
