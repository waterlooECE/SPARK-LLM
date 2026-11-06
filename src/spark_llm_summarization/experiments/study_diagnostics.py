"""Offline diagnostics joining completed campaign exports with quality evidence."""

from collections import Counter, defaultdict
import csv
import hashlib
import json
from pathlib import Path
import shutil
import statistics

from spark_llm_summarization.artifacts import (
    file_sha256,
    read_json,
    save_source_snapshot,
    write_new,
)
from spark_llm_summarization.experiments.bundles import result_file_signatures
from spark_llm_summarization.experiments.performance import work_aware_metrics
from spark_llm_summarization.experiments.runner import attempt_state, attempts_for
from spark_llm_summarization.measurement.metrics import describe


EXECUTION_PHASE = "spark_repartition_and_document_execution"


def _checked_retry_history(campaign, report, quality, inputs) -> list[dict]:
    """Bind selected results and retry disclosures to every original attempt."""
    plan = read_json(campaign / "plan.json")
    planned = {run["run_id"]: run for run in plan["order"]}
    runs = {run["run_id"]: run for run in report["runs"]}
    scores = {run["run_id"]: run for run in quality["runs"]}
    if (
        plan["campaign_id"] != report["campaign_id"]
        or len(planned) != len(plan["order"])
        or len(runs) != len(report["runs"])
        or len(scores) != len(quality["runs"])
        or planned.keys() != runs.keys()
        or planned.keys() != scores.keys()
        or report["run_states"] != {"success": len(planned)}
    ):
        raise ValueError("Retry review must cover exactly the distinct planned runs")

    if (
        report["attempts"] != quality["attempts"]
        or dict(Counter(row.get("state") for row in report["attempts"]))
        != report["attempt_states"]
    ):
        raise ValueError("Performance and quality attempt histories differ")

    raw_names = {
        name
        for name in result_file_signatures(campaign)
        if Path(name).parts[0] != "reports"
    }
    if raw_names != inputs.keys():
        raise ValueError(
            "Retry provenance must retain the complete raw input inventory"
        )

    by_run = defaultdict(list)
    for record in report["attempts"]:
        by_run[record["run_id"]].append(record)

    raw_runs = {path.name for path in (campaign / "attempts").iterdir()}
    if by_run.keys() != planned.keys() or raw_runs != planned.keys():
        raise ValueError("Retry history includes missing or unknown planned runs")

    disclosures = []
    for identifier, planned_run in planned.items():
        run = runs[identifier]
        records = by_run[identifier]
        paths = attempts_for(campaign, identifier)
        if (
            len(records) != len(paths)
            or type(run["attempt_count"]) is not int
            or run["attempt_count"] != len(paths)
            or run["state"] != "success"
            or records[-1]["state"] != "success"
            or run["result"] != records[-1]["path"] + "/result"
            or scores[identifier]["result"] != run["result"]
            or any(run.get(key) != value for key, value in planned_run.items())
        ):
            raise ValueError(
                f"Review must select the final successful attempt: {identifier}"
            )

        for number, (record, attempt) in enumerate(zip(records, paths), 1):
            expected = f"attempts/{identifier}/attempt-{number:04d}"
            if (
                attempt.relative_to(campaign).as_posix() != expected
                or record["path"] != expected
                or record["attempt"] != attempt.name
                or record["state"] != attempt_state(attempt)
            ):
                raise ValueError(f"Altered or incomplete attempt history: {identifier}")

            for filename, key in (
                ("status.json", "status"),
                ("exclusion.json", "exclusion"),
            ):
                path = attempt / filename
                original = read_json(path) if path.is_file() else None
                if record.get(key) != original:
                    raise ValueError(
                        f"Attempt disclosure differs from raw evidence: {identifier}"
                    )

            request = read_json(attempt / "request.json")
            if (
                request["campaign_id"] != plan["campaign_id"]
                or request["run"] != planned_run
                or type(request["attempt_number"]) is not int
                or request["attempt_number"] != number
                or request.get("retried_outside_original_order", False)
                is not (number > 1)
            ):
                raise ValueError(
                    f"Missing or inconsistent explicit retry request: {identifier}"
                )

            if number > 1:
                failure = request.get("previous_attempt_revalidation_failure")
                if records[number - 2]["state"] == "success" and (
                    not isinstance(failure, dict)
                    or failure.get("attempt") != records[number - 2]["attempt"]
                    or not isinstance(failure.get("error"), str)
                ):
                    raise ValueError(
                        f"Successful attempt was repeated without a revalidation failure: {identifier}"
                    )

                disclosure = dict(
                    run_id=identifier,
                    attempt=attempt.name,
                    retried_outside_original_order=True,
                )
                if failure is not None:
                    disclosure["previous_attempt_revalidation_failure"] = failure

                disclosures.append(disclosure)

    return disclosures


def checked_inputs(
    root: Path,
    campaign: str,
    *,
    purpose: str = "benchmark",
    campaign_directory: Path | None = None,
    export_directory: Path | None = None,
    quality_directory: Path | None = None,
    allow_retries: bool = False,
) -> tuple[dict, dict, dict]:
    """Check a complete export and its quality assessment against the raw inputs.

    Explicit directory paths support exports outside the named analysis layout.
    Inconclusive output preservation remains valid diagnostic input when every
    required comparison passed structural validation.
    Retry-aware consumers also bind both reports to the final successful attempt
    and retain every earlier attempt and explicit retry request.
    """
    if purpose not in {"benchmark", "calibration"}:
        raise ValueError("Diagnostics require benchmark or calibration evidence")

    raw_directory = campaign_directory or root / "evidence" / campaign
    export = export_directory or root / f"{campaign}-export"
    quality_directory = quality_directory or root / f"{campaign}-quality"
    provenance = read_json(export / "provenance.json")
    quality_provenance = read_json(quality_directory / "provenance.json")
    report = read_json(export / "campaign-summary.json")
    quality = read_json(quality_directory / "quality-report.json")

    if (
        provenance["purpose"] != purpose
        or provenance["complete"] is not True
        or report["complete"] is not True
        or set(report["run_states"]) != {"success"}
        or (not allow_retries and set(report["attempt_states"]) != {"success"})
        or report["campaign_id"] != quality["campaign_id"]
        or provenance["campaign_id"] != report["campaign_id"]
        or quality["acceptance"]["structural_validation"] != "pass"
        or quality["acceptance"]["assessed_comparisons"]
        != quality["acceptance"]["required_comparisons"]
    ):
        raise ValueError(
            f"Diagnostics need complete structurally valid {purpose} evidence"
        )

    quality_inputs = {
        name: digest
        for name, digest in quality_provenance["input_files"].items()
        if not name.startswith("reports/")
    }
    if provenance["input_files"] != quality_inputs:
        raise ValueError("Performance and quality analysis used different raw evidence")

    for directory, manifest in (
        (export, provenance),
        (quality_directory, quality_provenance),
    ):
        for name, expected in manifest["output_files"].items():
            if file_sha256(directory / name) != expected:
                raise ValueError(f"Altered analysis output: {campaign}/{name}")

    for name, expected in provenance["input_files"].items():
        if file_sha256(raw_directory / name) != expected:
            raise ValueError(f"Altered raw input: {campaign}/{name}")

    if allow_retries:
        report["retry_disclosures"] = _checked_retry_history(
            raw_directory, report, quality, provenance["input_files"]
        )

    return report, quality, provenance


def run_observation(campaign: Path, run: dict, quality: dict) -> dict:
    """Join disjoint driver phases, worker completion tails and physical chunk batches."""
    result = campaign / run["result"]
    metrics = read_json(result / "metrics.json")
    config = read_json(result / "resolved-config.json")
    timing = read_json(result / "timing.json")
    phases = metrics["driver_phases"]
    intervals = sorted(
        (phase["start_monotonic_ns"], phase["finish_monotonic_ns"])
        for phase in phases.values()
    )
    if (
        any(left[1] > right[0] for left, right in zip(intervals, intervals[1:]))
        or intervals[0][0] < timing["start_monotonic_ns"]
        or intervals[-1][1] > timing["finish_monotonic_ns"]
        or metrics["spark_failed_tasks"] != 0
        or metrics["spark_retried_tasks"] != 0
        or any(w["gpu_sample_error_count"] for w in metrics["workers"].values())
    ):
        raise ValueError(f"Invalid phases, tasks or GPU samples: {run['run_id']}")

    replicas = read_json(result / "worker-pool.json")["replicas"]
    if any(replica["model_identity"]["model_load_count"] != 1 for replica in replicas):
        raise ValueError("Each persistent replica must load its model once")

    width = config["batching"]["chunk_width"]
    performance = work_aware_metrics(metrics, width)
    merge = metrics["work_by_stage"].get("merge", {})
    workers = list(metrics["workers"].values())
    generation = sum(worker["document_gpu_generation_seconds"] for worker in workers)

    return dict(
        campaign=campaign.name,
        campaign_id=quality["campaign_id"],
        **{
            key: run[key]
            for key in (
                "run_id",
                "condition_id",
                "profile",
                "policy",
                "gpu_workers",
                "repetition",
                "order_index",
                "complete_job_seconds",
                "documents_per_second",
                "source_tokens_per_second",
                "documents_per_allocated_gpu_hour",
            )
        },
        partitions=config["execution"]["partitions"],
        chunk_width=width,
        document_count=metrics["document_count"],
        source_tokens=metrics["source_tokens"],
        chunk_calls=metrics["work"]["chunk_calls"],
        merge_calls=metrics["work"].get("merge_calls", 0),
        generated_tokens=metrics["work"]["generated_tokens"],
        summary_set_sha256=hashlib.sha256(
            json.dumps(run["output_hashes"], sort_keys=True).encode()
        ).hexdigest(),
        rouge1_f1=quality["mean"]["rouge1"]["fmeasure"],
        rouge2_f1=quality["mean"]["rouge2"]["fmeasure"],
        rouge_l_f1=quality["mean"]["rougeL"]["fmeasure"],
        start_wall_time_ns=timing["start_wall_time_ns"],
        execution_phase_seconds=phases[EXECUTION_PHASE]["seconds"],
        outside_execution_seconds=(
            metrics["complete_job_seconds"] - phases[EXECUTION_PHASE]["seconds"]
        ),
        initialization_warmup_seconds=phases[
            "allocation_model_initialization_and_warmup"
        ]["seconds"],
        corpus_preparation_seconds=phases["corpus_preparation"]["seconds"],
        partition_assignment_ms=1000 * phases["partition_assignment"]["seconds"],
        summed_generation_seconds=generation,
        summed_chunk_generation_seconds=performance["summed_chunk_generation_seconds"],
        merge_generation_percent=(
            100 * merge.get("gpu_execution_seconds", 0) / generation
            if generation
            else None
        ),
        average_worker_drain_seconds=performance["average_worker_drain_seconds"],
        final_worker_only_seconds=performance["final_worker_only_seconds"],
        task_max_to_median=metrics["document_partition_tasks"]["max_to_median"],
        peak_device_memory_bytes=performance["peak_sampled_device_memory_bytes"],
        sampled_gpu_utilization_percent=(
            sum(
                w["sampled_device_utilization_mean_percent"] * w["gpu_sample_count"]
                for w in workers
            )
            / sum(w["gpu_sample_count"] for w in workers)
        ),
        worker_generation_seconds={
            host: worker["document_gpu_generation_seconds"]
            for host, worker in metrics["workers"].items()
        },
        partition_hosts={
            str(task["partition_id"]): task["task"]["host"]
            for task in metrics["document_tasks"]
        },
        **{
            key: performance[key]
            for key in (
                "physical_chunk_batches",
                "mean_chunk_batch_width",
                "full_chunk_batch_percent",
                "padding_input_slot_percent",
                "inactive_generation_slot_percent",
                "chunk_requests_per_generation_second",
                "chunk_batch_histogram",
            )
        },
        spark_failed_tasks=metrics["spark_failed_tasks"],
        spark_retried_tasks=metrics["spark_retried_tasks"],
        gpu_sample_errors=sum(w["gpu_sample_error_count"] for w in workers),
    )


def condition_statistics(observations: list[dict]) -> list[dict]:
    """Rank every condition by observed range; never turn timing ranks into exclusions."""
    groups = defaultdict(list)
    for row in observations:
        groups[row["campaign"], row["condition_id"]].append(row)

    conditions = []
    for (campaign, identifier), rows in groups.items():
        rows.sort(key=lambda row: row["repetition"])
        durations = [row["complete_job_seconds"] for row in rows]
        conditions.append(
            dict(
                campaign=campaign,
                condition_id=identifier,
                run_ids=[row["run_id"] for row in rows],
                runtimes=durations,
                runtime=describe(durations),
                relative_range_percent=100
                * (max(durations) - min(durations))
                / statistics.median(durations),
                output_sets=len({row["summary_set_sha256"] for row in rows}),
                average_drains=[row["average_worker_drain_seconds"] for row in rows],
                final_worker_intervals=[
                    row["final_worker_only_seconds"] for row in rows
                ],
                generated_tokens=[row["generated_tokens"] for row in rows],
                required_rerun=False,
                excluded=False,
            )
        )

    return sorted(
        conditions, key=lambda row: row["relative_range_percent"], reverse=True
    )


def matched_effects(observations: list[dict], baseline: str, candidate: str) -> dict:
    """Calculate ratios within repetitions before aggregating; preserve contributing IDs."""
    before = {r["repetition"]: r for r in observations if r["condition_id"] == baseline}
    after = {r["repetition"]: r for r in observations if r["condition_id"] == candidate}
    if not before or before.keys() != after.keys():
        raise ValueError("A matched effect needs both conditions in every repetition")

    pairs = []
    for repetition in sorted(before):
        left, right = before[repetition], after[repetition]
        pairs.append(
            dict(
                repetition=repetition,
                baseline_run=left["run_id"],
                candidate_run=right["run_id"],
                speedup=left["complete_job_seconds"] / right["complete_job_seconds"],
                percent_time_saved=100
                * (1 - right["complete_job_seconds"] / left["complete_job_seconds"]),
                generated_token_difference=right["generated_tokens"]
                - left["generated_tokens"],
                output_identical=left["summary_set_sha256"]
                == right["summary_set_sha256"],
                start_time_gap_hours=abs(
                    right["start_wall_time_ns"] - left["start_wall_time_ns"]
                )
                / 3.6e12,
            )
        )

    return dict(
        baseline=baseline,
        candidate=candidate,
        pairs=pairs,
        speedup=describe([row["speedup"] for row in pairs]),
        percent_time_saved=describe([row["percent_time_saved"] for row in pairs]),
    )


def treatment_effects(observations: list[dict]) -> list[dict]:
    """Reuse matched ratios for width and partition changes within declared controls."""
    results = []
    for treatment, fixed in (
        ("chunk_width", "partitions"),
        ("partitions", "chunk_width"),
    ):
        groups = defaultdict(dict)
        for row in observations:
            key = tuple(
                row[field]
                for field in (
                    "campaign",
                    "profile",
                    "policy",
                    "gpu_workers",
                    fixed,
                )
            )
            groups[key][row[treatment]] = row["condition_id"]

        for key, members in groups.items():
            levels = sorted(members)
            for level in levels[1:]:
                results.append(
                    dict(
                        treatment=treatment,
                        campaign=key[0],
                        profile=key[1],
                        policy=key[2],
                        levels=[levels[0], level],
                        **matched_effects(
                            observations, members[levels[0]], members[level]
                        ),
                    )
                )

    return results


def plot_job_times(observations: list[dict], output: Path) -> None:
    """Show measured scalar/batched job times with all repetitions and observed ranges."""
    from matplotlib.backends.backend_agg import FigureCanvasAgg
    from matplotlib.figure import Figure

    from spark_llm_summarization.experiments.chart_style import series_style

    figure = Figure(figsize=(7.5, 3.5), layout="constrained")
    FigureCanvasAgg(figure)
    axes = figure.subplots(1, 3, sharey=True)
    for axis, profile in zip(axes, ("low", "high", "natural")):
        for policy, offset, label in (
            ("equal_count", -0.18, "Equal count"),
            ("token_balanced", 0.18, "Token balanced"),
        ):
            color = series_style(policy, bar=True)["color"]
            for index, width in enumerate((1, 4)):
                times = [
                    row["complete_job_seconds"]
                    for row in observations
                    if row["profile"] == profile
                    and row["policy"] == policy
                    and row["gpu_workers"] == 3
                    and row["partitions"] == 12
                    and row["chunk_width"] == width
                ]
                middle = statistics.median(times)
                axis.bar(
                    index + offset,
                    middle,
                    width=0.34,
                    color=color,
                    alpha=0.8,
                    label=label if index == 0 else None,
                )
                axis.errorbar(
                    index + offset,
                    middle,
                    yerr=[[middle - min(times)], [max(times) - middle]],
                    color="black",
                    capsize=3,
                    linewidth=1,
                )
                axis.scatter(
                    [index + offset] * len(times), times, s=14, color="black", zorder=3
                )
        axis.set_xticks([0, 1], ["Width 1", "Width 4"])
        axis.set_title(profile.capitalize())
        axis.set_ylim(0, 600)
        axis.grid(axis="y", alpha=0.2)
    axes[0].set_ylabel("Complete-job time (s)")
    axes[0].legend(fontsize=8)
    for extension in ("png", "pdf"):
        figure.savefig(
            output / f"batching-job-times.{extension}",
            dpi=180,
            metadata={"CreationDate": None, "ModDate": None}
            if extension == "pdf"
            else {"Software": "Study diagnostics"},
        )


def analyze_study(root: Path, output: Path) -> dict:
    """Publish joined diagnostics without changing frozen evidence or acceptance rules."""
    root, output = Path(root).resolve(), Path(output).resolve()
    if output.exists() or output.is_relative_to(root / "evidence"):
        raise ValueError("Use a new analysis directory outside the retained evidence")

    observations, quality_reports, manifests, comparisons = [], {}, {}, {}
    unique_summaries = set()
    for campaign in ("principal", "natural"):
        report, quality, provenance = checked_inputs(root, campaign)
        scored = {run["run_id"]: run for run in quality["runs"]}
        for run in report["runs"]:
            score = dict(scored[run["run_id"]], campaign_id=quality["campaign_id"])
            unique_summaries.update(
                tuple(
                    document[key]
                    for key in (
                        "source_sha256",
                        "reference_sha256",
                        "summary_sha256",
                    )
                )
                for document in score["per_document"]
            )
            observations.append(
                run_observation(root / "evidence" / campaign, run, score)
            )
        quality_reports[campaign] = dict(
            acceptance=quality["acceptance"],
            metrics=quality["metrics"],
            comparisons=quality["comparisons"],
        )
        manifests[campaign] = provenance["input_files"]
        comparisons[campaign] = {
            key: report.get(key, [])
            for key in (
                "policy_comparisons",
                "batching_interactions",
                "partition_count_sensitivity",
                "strong_scaling",
            )
        }

    conditions = condition_statistics(observations)
    data = dict(
        format_version=1,
        purpose="benchmark",
        complete=True,
        observations=observations,
        conditions=conditions,
        quality=quality_reports,
        comparisons=comparisons,
        treatment_effects=treatment_effects(observations),
        unique_summary_triples=len(unique_summaries),
        required_reruns=[],
        exclusions=[],
        review_method="All conditions ranked by descriptive within-condition range; no statistical outlier test or timing-based exclusion.",
    )
    output.mkdir(parents=True)
    save_source_snapshot(output)
    entrypoint = Path(__file__).resolve().parents[3] / "scripts/analyze_study.py"
    shutil.copyfile(entrypoint, output / "source/scripts/analyze_study.py")
    plot_job_times(observations, output)
    write_new(output / "study.json", data)
    for name, rows in (("runs", observations), ("rerun-review", conditions)):
        with (output / f"{name}.csv").open("x", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(
                {
                    key: json.dumps(value, sort_keys=True)
                    if isinstance(value, (dict, list))
                    else value
                    for key, value in row.items()
                }
                for row in rows
            )

    for campaign, files in manifests.items():
        for name, expected in files.items():
            if file_sha256(root / "evidence" / campaign / name) != expected:
                raise ValueError(f"Input changed during diagnostics: {campaign}/{name}")

    write_new(
        output / "provenance.json",
        dict(
            input_files=manifests,
            inputs_unchanged=True,
            source_sha256=file_sha256(Path(__file__)),
            analysis_inputs={
                str(path.relative_to(root)): file_sha256(path)
                for campaign in manifests
                for path in (
                    root / f"{campaign}-export/provenance.json",
                    root / f"{campaign}-quality/quality-report.json",
                )
            },
            output_files={
                path.name: file_sha256(path)
                for path in sorted(output.iterdir())
                if path.is_file()
            },
        ),
    )
    return data
