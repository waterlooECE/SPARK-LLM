"""Compare the verified 14B snapshot with the retained matched smaller cohorts."""

import argparse
from collections import defaultdict
import csv
import hashlib
import json
from pathlib import Path
from statistics import median
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from spark_llm_summarization.artifacts import file_sha256
from spark_llm_summarization.experiments.performance import work_aware_metrics
from spark_llm_summarization.measurement.nebula_comparison import (
    frozen_cohort,
    match_cohorts,
)
from spark_llm_summarization.measurement.traces import read_events


ROOT = Path(__file__).resolve().parents[1]
RETAINED = ROOT / "evidence/nebula-model-comparison"
METRICS = (
    "complete_job_seconds",
    "paired_speedup",
    "generated_tokens",
    "reserved_gib",
    "rouge_l_f1",
    "final_cap_hits",
)


def read(path):
    return json.loads(path.read_bytes())


def ending_count(result, reports):
    """Count caps on the final logical call, which may be a chunk or merge."""
    session = read(result / "raw/session.json")
    session["directory"] = str((result / "raw").resolve())
    calls = {}
    for row in read_events(session):
        if row["event"] == "call_completed":
            identifier = row["call_id"]
            assert identifier not in calls, identifier
            calls[identifier] = row["statistics"]["hit_token_cap"]

    plans = read(result / "plans.json")
    assert len(plans) == reports
    final_calls = [calls[f"{document}/{plan['final_node_id']}"] for document, plan in plans.items()]
    assert all(type(value) is bool for value in final_calls)
    return sum(final_calls)


def accepted_rows(cohort, selection, protocol):
    """Use the accepted attempt selected in the snapshot, excluding retry costs."""
    campaign = cohort["campaign"]
    rows = []
    ending_results = {}
    for identifier, planned in cohort["runs"].items():
        if identifier not in selection["runs"]:
            continue

        receipt = selection["runs"][identifier]
        condition = cohort["conditions"][planned["condition_id"]]
        attempt = campaign / "attempts" / identifier / receipt["attempt"]
        result = attempt / "result"
        for name, digest in selection["hashes"][identifier].items():
            assert file_sha256(attempt / name) == digest, (identifier, name)

        accepted = read(result / "accepted.json")
        config = read(result / "resolved-config.json")
        status = read(attempt / "status.json")
        metrics = read(result / "metrics.json")
        timing = read(result / "timing.json")
        replicas = read(result / "worker-pool.json")["replicas"]
        quality = read(result / "quality.json")
        queue = read(attempt / "queue/finish.json")
        seconds = (timing["finish_monotonic_ns"] - timing["start_monotonic_ns"]) / 1e9
        assert status["success"] and status["exit_code"] == 0 and accepted["success"]
        assert read(result / "analysis-complete.json")["success"]
        assert accepted["manifest_sha256"] == condition["planned"]["manifest_sha256"]
        assert config == condition["config"] and queue == receipt["terminal_queue"]
        assert queue["exit_code"] == 0 and queue["cleanup_complete"]
        assert seconds > 0 and seconds == metrics["complete_job_seconds"]
        assert seconds == receipt["complete_job_seconds"] == timing["complete_job_seconds"]
        assert metrics["document_count"] == len(quality["per_document"]) == protocol["document_count"]
        assert metrics["source_tokens"] == protocol["source_tokens"]
        assert metrics["allocated_gpus"] == len(replicas) == 1
        assert replicas[0]["model_identity"]["gpu_uuid"] == protocol["gpu_uuid"]
        assert replicas[0]["model_identity"]["model_load_count"] == 1

        work = metrics["work"]
        observed = work_aware_metrics(metrics, config["batching"]["chunk_width"])
        output_hash = hashlib.sha256(
            json.dumps(accepted["summaries"], sort_keys=True).encode()
        ).hexdigest()
        # The trace is examined per run because identical text alone does not bind stopping.
        caps = ending_count(result, metrics["document_count"])
        ending_results[identifier] = dict(summary_set_sha256=output_hash, cap_hits=caps)
        rows.append(dict(
            model="14B", run_id=identifier, condition_id=planned["condition_id"],
            repetition=planned["repetition"], attempt=attempt.name,
            complete_job_seconds=seconds, generated_tokens=work["generated_tokens"],
            reserved_gib=observed["pytorch_peak_reserved_bytes"] / 2**30,
            rouge_l_f1=quality["mean"]["fmeasure"], final_cap_hits=caps,
            mean_chunk_batch_width=observed["mean_chunk_batch_width"],
            full_chunk_batch_percent=observed["full_chunk_batch_percent"],
            inactive_generation_slot_percent=observed["inactive_generation_slot_percent"],
            chunk_calls=work["chunk_calls"], merge_calls=work["merge_calls"],
            summary_set_sha256=output_hash,
        ))

    assert {row["run_id"] for row in rows} == set(selection["runs"])
    return rows, ending_results


def retained_rows():
    manifest = read(RETAINED / "manifest.json")
    for name, digest in manifest["files"].items():
        assert file_sha256(RETAINED / name) == digest, name

    cap_counts = {}
    for model, folder in (("1.5B", "endings-1p5b"), ("7B", "endings-7b")):
        for condition in read(RETAINED / folder / "screen.json")["conditions"]:
            cap_counts[model, condition["condition_id"]] = condition["counts"]["hit_token_cap"]

    rows = []
    numeric = (*METRICS[:-1], "mean_chunk_batch_width", "full_chunk_batch_percent",
               "inactive_generation_slot_percent", "chunk_calls", "merge_calls")
    with (RETAINED / "runs.csv").open() as file:
        for source in csv.DictReader(file):
            row = {key: source[key] for key in ("model", "run_id", "condition_id", "attempt",
                                               "summary_set_sha256")}
            row.update({key: float(source[key]) for key in numeric})
            row["repetition"] = int(source["repetition"])
            row["final_cap_hits"] = cap_counts[row["model"], row["condition_id"]]
            rows.append(row)

    assert len(rows) == manifest["accepted_timings"]
    return rows


def aggregate(rows, baseline):
    baselines = {
        (row["model"], row["repetition"]): row["complete_job_seconds"]
        for row in rows if row["condition_id"] == baseline
    }
    groups = defaultdict(list)
    for row in rows:
        paired = baselines[row["model"], row["repetition"]] / row["complete_job_seconds"]
        if "paired_speedup" in row:
            assert row["paired_speedup"] == paired
        row["paired_speedup"] = paired
        groups[row["model"], row["condition_id"]].append(row)

    summaries = {}
    for (model, condition), members in sorted(groups.items()):
        metrics = {}
        for metric in (*METRICS, "mean_chunk_batch_width", "full_chunk_batch_percent",
                       "inactive_generation_slot_percent", "chunk_calls", "merge_calls"):
            values = [row[metric] for row in members]
            metrics[metric] = dict(median=median(values), min=min(values), max=max(values))

        summaries.setdefault(model, {})[condition] = dict(
            n=len(members), repetitions=sorted(row["repetition"] for row in members),
            distinct_outputs=len({row["summary_set_sha256"] for row in members}),
            **metrics,
        )
    return summaries


def audited_quality(directory: Path, transfer: dict, plan: dict) -> dict:
    """Bind the completed quality assessment to the audited campaign."""
    receipts = {
        "final-audit.json": "final_audit_sha256",
        "analysis-workflow.json": "final_analysis_receipt_sha256",
        "quality-report.json": "final_quality_report_sha256",
    }
    for filename, key in receipts.items():
        if file_sha256(directory / filename) != transfer[key]:
            raise ValueError(f"Completion evidence changed: {filename}")

    audit = read(directory / "final-audit.json")
    if (
        audit["campaign_id"] != plan["campaign_id"]
        or audit["plan_sha256"] != transfer["frozen_plan_sha256"]
        or audit["full_validation"] is not True
        or audit["local_and_server_reports_identical"] is not True
        or file_sha256(directory / "final-summary.json") != audit["summary_sha256"]
        or transfer["accepted_run_ids"] != [run["run_id"] for run in plan["order"]]
    ):
        raise ValueError("The selected runs do not match the completed campaign audit")

    workflow = read(directory / "analysis-workflow.json")
    report = read(directory / "quality-report.json")
    acceptance = report["acceptance"]
    comparisons = acceptance["comparisons"]
    if (
        workflow["execution"] != "complete"
        or workflow["quality"] != acceptance["status"]
        or report["campaign_id"] != plan["campaign_id"]
        or report["campaign_complete"] is not True
        or report["unscored_runs"]
        or acceptance["structural_validation"] != "pass"
        or len(comparisons) != 45
        or acceptance["required_comparisons"] != len(comparisons)
        or acceptance["assessed_comparisons"] != len(comparisons)
        or any(row["structural_validation"] != "pass" for row in comparisons)
    ):
        raise ValueError("The completed campaign lacks all 45 structural comparisons")

    return dict(
        reference_overlap_and_stopping_only=True,
        full_preservation_verdict=acceptance["relative_output_preservation"],
        structural_validation=acceptance["structural_validation"],
        required_comparisons=acceptance["required_comparisons"],
        assessed_comparisons=acceptance["assessed_comparisons"],
        requirements_sha256=acceptance["requirements_sha256"],
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", type=Path, required=True)
    parser.add_argument("--study", type=Path, required=True)
    parser.add_argument("--smaller-study", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--completion-evidence", type=Path)
    args = parser.parse_args()

    snapshot = args.snapshot
    selection = read(snapshot / "selection.json")
    transfer = read(snapshot / "transfer-verification.json")
    assert transfer["accepted_run_ids"] == list(selection["runs"])
    assert transfer["frozen_plan_sha256"] == selection["plan_sha256"]
    protocol = read(ROOT / "configs/experiments/nebula/model-comparison.json")
    smaller = protocol["models"]["1.5B"]
    study = args.study
    plan = read(study / "input-shape/plan.json")
    config = read(study / "input-shape" / plan["conditions"][0]["config"])
    sources = {}
    cohort = frozen_cohort(study, {
        "campaign_id": plan["campaign_id"], "plan_sha256": selection["plan_sha256"],
        "name": config["model"]["name"], "revision": config["model"]["revision"],
    }, protocol, sources)
    match_cohorts(frozen_cohort(args.smaller_study, smaller, protocol, sources), cohort)

    quality = dict(reference_overlap_and_stopping_only=True, full_preservation_verdict=None)
    if args.completion_evidence is not None:
        quality = audited_quality(args.completion_evidence, transfer, plan)

    new, endings = accepted_rows(cohort, selection, protocol)
    rows = retained_rows() + new
    summaries = aggregate(rows, protocol["baseline_condition"])
    assert all(set(model) == set(cohort["conditions"]) for model in summaries.values())
    ratios = {
        condition: {
            smaller_model: data["complete_job_seconds"]["median"] /
            summaries[smaller_model][condition]["complete_job_seconds"]["median"]
            for smaller_model in ("1.5B", "7B")
        }
        for condition, data in summaries["14B"].items()
    }
    output = args.output
    output.mkdir(parents=True)
    payload = dict(
        campaign_id=plan["campaign_id"], transfer=transfer, conditions=summaries,
        runs=rows, ratios_14b=ratios, ending_checks=endings,
        control=dict(documents=protocol["document_count"], gpu_uuid=protocol["gpu_uuid"],
                     output_cap=protocol["output_budget"], baseline=protocol["baseline_condition"]),
        retained_manifest_sha256=file_sha256(RETAINED / "manifest.json"),
        quality=quality,
    )
    (output / "comparison.json").write_text(json.dumps(payload, indent=2) + "\n")
    with (output / "runs.csv").open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    main()
