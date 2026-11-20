"""Prepare an offline model comparison from frozen plans and completed analyses."""

import copy
import csv
import hashlib
import json
import math
from pathlib import Path
from statistics import mean, median, stdev

from ..artifacts import file_sha256
from ..publication.nebula import SHAPES


def _read(path: Path) -> dict:
    return json.loads(path.read_text())


def _member(directory: Path, name: str) -> Path:
    path = directory / name
    if Path(name).is_absolute() or path.is_symlink():
        raise ValueError(f"Unsafe saved-input path: {name}")

    if not path.resolve().is_relative_to(directory.resolve()):
        raise ValueError(f"Saved input is outside its directory: {name}")

    return path


def _checked(path: Path, expected: str, sources: dict) -> None:
    actual = file_sha256(path)
    if actual != expected:
        raise ValueError(f"Changed saved input: {path}")

    sources[str(path.resolve())] = actual


def _control_signature(config: dict) -> dict:
    result = copy.deepcopy(config)
    for key in ("name", "revision"):
        result["model"].pop(key)

    return result


def frozen_cohort(study: Path, model: dict, protocol: dict, sources: dict) -> dict:
    """Verify the fixed workload and controls without inspecting partial results."""
    campaign = study.resolve() / "input-shape"
    _checked(campaign / "plan.json", model["plan_sha256"], sources)
    plan = _read(campaign / "plan.json")
    expected = {f"s{size}-b{width}" for size, width in SHAPES}
    order = plan["order"]
    runs = {row["run_id"]: row for row in order}
    expected_runs = {
        f"r{rep:03d}-{condition}"
        for condition in expected
        for rep in range(1, protocol["repetitions"] + 1)
    }
    if (
        plan["campaign_id"] != model["campaign_id"]
        or plan["purpose"] != "benchmark"
        or plan["repetitions"] != 3
        or len(order) != 33
        or set(runs) != expected_runs
        or len(plan["conditions"]) != 11
        or {row["id"] for row in plan["conditions"]} != expected
    ):
        raise ValueError("The frozen cohort must contain eleven shapes and 33 runs")

    for name, digest in plan["files"].items():
        _checked(_member(campaign, name), digest, sources)

    conditions = {}
    for condition in plan["conditions"]:
        config = _read(_member(campaign, condition["config"]))
        manifest = _read(_member(campaign, condition["manifest"]))
        documents = manifest["documents"]
        if (
            config["model"]["name"] != model["name"]
            or config["model"]["revision"] != model["revision"]
            or config["model"]["weight_format"] != "fp16"
            or config["model"]["precision"] != "float16"
            or config["generation"]["max_new_tokens"] != protocol["output_budget"]
            or config["merge"]["max_source_tokens"] != protocol["merge_source_tokens"]
            or config["execution"]["gpu_workers"] != 1
            or config["execution"]["partitions"] != 12
            or config["batching"]["max_inflight_documents"] != 2
            or config["batching"]["merge_width"] != 1
            or len(documents) != protocol["document_count"]
            or len({row["document_id"] for row in documents}) != len(documents)
            or sum(row["source_token_count"] for row in documents)
            != protocol["source_tokens"]
        ):
            raise ValueError("The frozen model, workload or output controls differ")

        conditions[condition["id"]] = dict(
            planned=condition,
            config=config,
            controls=_control_signature(config),
            documents=documents,
        )

    return dict(campaign=campaign, model=model, runs=runs, conditions=conditions)


def match_cohorts(small: dict, large: dict) -> None:
    """Allow only the two declared model identifiers to change across cohorts."""
    for identifier, first in small["conditions"].items():
        second = large["conditions"][identifier]
        if first["controls"] != second["controls"]:
            raise ValueError(f"Cross-model execution controls differ: {identifier}")

        if first["documents"] != second["documents"]:
            raise ValueError(
                f"Ordered sources, references or token counts differ: {identifier}"
            )


def _analysis_inputs(
    campaign: Path, analysis: Path, model: dict, sources: dict
) -> None:
    for name in ("input-shape-export", "input-shape-quality"):
        directory = analysis / name
        provenance_path = directory / "provenance.json"
        provenance = _read(provenance_path)
        if provenance["campaign_id"] != model["campaign_id"]:
            raise ValueError("The saved analysis belongs to a different model cohort")

        sources[str(provenance_path.resolve())] = file_sha256(provenance_path)
        for filename, digest in provenance["input_files"].items():
            _checked(_member(campaign, filename), digest, sources)
        for filename, digest in provenance["output_files"].items():
            _checked(_member(directory, filename), digest, sources)


def require_completed(
    summary: dict, plot: dict, quality: dict, cohort: dict, protocol: dict
) -> None:
    """Reject partial campaigns and unresolved structural failures before analysis."""
    expected = set(cohort["runs"])
    decision = quality["acceptance"]
    pairs = decision["comparisons"]
    if (
        summary["campaign_id"] != cohort["model"]["campaign_id"]
        or plot["campaign_id"] != summary["campaign_id"]
        or quality["campaign_id"] != summary["campaign_id"]
        or summary["complete"] is not True
        or plot["complete"] is not True
        or quality["campaign_complete"] is not True
        or quality["unscored_runs"]
        or summary["run_states"] != {"success": 33}
        or len(summary["runs"]) != 33
        or len(plot["runs"]) != 33
        or {row["run_id"] for row in summary["runs"]} != expected
        or {row["run_id"] for row in plot["runs"]} != expected
        or decision["structural_validation"] != "pass"
        or decision["status"] not in {"pass", "inconclusive"}
        or decision["required_comparisons"] != protocol["required_output_pairs"]
        or decision["assessed_comparisons"] != protocol["required_output_pairs"]
        or len(pairs) != protocol["required_output_pairs"]
        or decision["requirements_sha256"] != cohort["model"]["requirements_sha256"]
        or any(
            row["structural_validation"] != "pass"
            or row["baseline_state"] != "success"
            or row["candidate_state"] != "success"
            or row["status"] not in {"pass", "inconclusive"}
            for row in pairs
        )
    ):
        raise ValueError(
            "A full 33-run analysis and 45 structural comparisons are required"
        )


def driver_phases(timing: dict) -> list[dict]:
    """Keep top-level driver intervals separate from nested or GPU work counters."""
    start = timing["start_monotonic_ns"]
    finish = timing["finish_monotonic_ns"]
    phases = sorted(
        timing["phases"].items(), key=lambda item: item[1]["start_monotonic_ns"]
    )
    rows = []
    previous = start
    for name, phase in phases:
        left, right = phase["start_monotonic_ns"], phase["finish_monotonic_ns"]
        if left < previous or right < left or right > finish:
            raise ValueError("Top-level driver phases overlap or leave the job clock")

        elapsed = (right - left) / 1e9
        if not math.isclose(elapsed, phase["seconds"], abs_tol=1e-9):
            raise ValueError("Driver phase duration differs from its recorded clock")

        rows.append(dict(phase=name, seconds=elapsed))
        previous = right

    residual = timing["complete_job_seconds"] - sum(row["seconds"] for row in rows)
    if residual < -1e-8:
        raise ValueError("Driver phases exceed complete-job time")

    rows.append(dict(phase="unattributed_driver_gaps", seconds=max(0, residual)))
    return rows


def completed_cohort(
    label: str, cohort: dict, analysis: Path, protocol: dict, sources: dict
) -> dict:
    """Load verified accepted attempts; failed-attempt time stays separate."""
    campaign = cohort["campaign"]
    _analysis_inputs(campaign, analysis, cohort["model"], sources)
    exported = analysis / "input-shape-export"
    summary = _read(exported / "campaign-summary.json")
    plot = _read(exported / "plot-data.json")
    quality = _read(analysis / "input-shape-quality/quality-report.json")
    requirements = analysis / "input-shape-quality/requirements.json"
    _checked(requirements, cohort["model"]["requirements_sha256"], sources)
    require_completed(summary, plot, quality, cohort, protocol)
    expected_pairs = {tuple(pair) for pair in _read(requirements)["comparisons"]}
    if expected_pairs != {
        (row["baseline_run"], row["candidate_run"])
        for row in quality["acceptance"]["comparisons"]
    }:
        raise ValueError("Completed quality comparisons differ from the declared pairs")

    exported_runs = {row["run_id"]: row for row in summary["runs"]}
    rows, phases = [], []
    for run in plot["runs"]:
        identifier = run["run_id"]
        saved = exported_runs[identifier]
        planned = cohort["runs"][identifier]
        condition = cohort["conditions"][planned["condition_id"]]
        result = _member(campaign, saved["result"])
        if result.parts[-4:-2] != ("attempts", identifier) or result.name != "result":
            raise ValueError("Accepted result has an unexpected attempt location")

        originals = {}
        for name in ("timing", "resolved-config", "metrics", "worker-pool", "accepted"):
            path = result / f"{name}.json"
            expected = sources.get(str(path.resolve()), file_sha256(path))
            _checked(path, expected, sources)
            originals[name] = _read(path)
        config = originals["resolved-config"]
        timing = originals["timing"]
        metrics = originals["metrics"]
        replicas = originals["worker-pool"]["replicas"]
        elapsed = (timing["finish_monotonic_ns"] - timing["start_monotonic_ns"]) / 1e9
        if (
            config != condition["config"]
            or originals["accepted"].get("success") is not True
            or run["state"] != "success"
            or run["repetition"] != planned["repetition"]
            or run["condition_id"] != planned["condition_id"]
            or run["manifest_sha256"] != condition["planned"]["manifest_sha256"]
            or not math.isfinite(elapsed)
            or elapsed <= 0
            or any(
                not math.isclose(row["complete_job_seconds"], elapsed)
                for row in (run, saved, timing, metrics)
            )
            or metrics["document_count"] != protocol["document_count"]
            or metrics["source_tokens"] != protocol["source_tokens"]
            or len(replicas) != 1
            or replicas[0]["model_identity"]["gpu_uuid"] != protocol["gpu_uuid"]
            or replicas[0]["model_identity"]["model_load_count"] != 1
            or any(
                run[f"work_{key}"] != value for key, value in metrics["work"].items()
            )
        ):
            raise ValueError(
                f"Accepted model, work, clock or GPU controls differ: {identifier}"
            )

        worker = next(row for row in plot["workers"] if row["run_id"] == identifier)
        row = dict(
            model=label,
            run_id=identifier,
            condition_id=planned["condition_id"],
            repetition=planned["repetition"],
            job_start_wall_time_ns=timing.get("start_wall_time_ns"),
            job_finish_wall_time_ns=timing.get("finish_wall_time_ns"),
            complete_job_seconds=elapsed,
            llm_stage_seconds=run["llm_stage_seconds"],
            summed_chunk_generation_seconds=run["summed_chunk_generation_seconds"],
            source_tokens_per_second=metrics["source_tokens"] / elapsed,
            generated_tokens_per_second=metrics["work"]["generated_tokens"] / elapsed,
            generated_tokens=metrics["work"]["generated_tokens"],
            input_tokens=metrics["work"]["input_tokens"],
            payload_input_tokens=metrics["work"]["payload_input_tokens"],
            padding_tokens=metrics["work"]["padding_tokens"],
            eos_inactive_slots=metrics["work"]["eos_inactive_slots"],
            chunk_calls=metrics["work"]["chunk_calls"],
            merge_calls=metrics["work"]["merge_calls"],
            all_call_cap_hits=metrics["work"]["cap_hit_calls"],
            all_call_eos=metrics["work"]["eos_calls"],
            model_load_seconds=replicas[0]["model_identity"]["model_load_seconds"],
            mean_chunk_batch_width=run["mean_chunk_batch_width"],
            full_chunk_batch_percent=run["full_chunk_batch_percent"],
            padding_input_slot_percent=run["padding_input_slot_percent"],
            inactive_generation_slot_percent=run["inactive_generation_slot_percent"],
            reserved_gib=run["pytorch_peak_reserved_bytes"] / 2**30,
            sampled_gpu_utilization_percent=worker[
                "sampled_device_utilization_mean_percent"
            ],
            rouge_l_f1=run["rouge_l_f1"],
            summary_set_sha256=hashlib.sha256(
                json.dumps(saved["output_hashes"], sort_keys=True).encode()
            ).hexdigest(),
            attempt=result.parent.name,
        )
        rows.append(row)
        phases.extend(
            dict(model=label, run_id=identifier, **phase)
            for phase in driver_phases(timing)
        )

    return dict(
        rows=rows,
        phases=phases,
        quality=[
            dict(model=label, **row) for row in quality["acceptance"]["comparisons"]
        ],
        attempt_states=summary["attempt_states"],
        quality_verdict=quality["acceptance"]["status"],
    )


def paired_speedups(rows: list[dict], baseline: str) -> list[dict]:
    """Pair within a model and repetition, never across model cohorts."""
    controls = {
        (row["model"], row["repetition"]): row["complete_job_seconds"]
        for row in rows
        if row["condition_id"] == baseline
    }
    return [
        dict(
            row,
            paired_speedup=controls[row["model"], row["repetition"]]
            / row["complete_job_seconds"],
        )
        for row in rows
    ]


def condition_summaries(rows: list[dict]) -> list[dict]:
    result = []
    for model in dict.fromkeys(row["model"] for row in rows):
        for size, width in SHAPES:
            identifier = f"s{size}-b{width}"
            selected = [
                row
                for row in rows
                if row["model"] == model and row["condition_id"] == identifier
            ]
            times = [row["complete_job_seconds"] for row in selected]
            result.append(
                dict(
                    model=model,
                    condition_id=identifier,
                    timings=len(selected),
                    median_job_seconds=median(times),
                    min_job_seconds=min(times),
                    max_job_seconds=max(times),
                    job_time_cv_percent=100 * stdev(times) / mean(times),
                    min_paired_speedup=min(row["paired_speedup"] for row in selected),
                    max_paired_speedup=max(row["paired_speedup"] for row in selected),
                    distinct_summary_sets=len(
                        {row["summary_set_sha256"] for row in selected}
                    ),
                    min_rouge_l=min(row["rouge_l_f1"] for row in selected),
                    max_rouge_l=max(row["rouge_l_f1"] for row in selected),
                )
            )

    return result


def _csv(path: Path, rows: list[dict]) -> None:
    with path.open("w", newline="") as stream:
        if rows:
            fields = list(dict.fromkeys(key for row in rows for key in row))
            writer = csv.DictWriter(stream, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)


def prepare_comparison(
    root: Path,
    protocol_path: Path,
    small_study: Path,
    small_analysis: Path,
    large_study: Path,
    output: Path,
    *,
    large_analysis: Path | None = None,
) -> dict:
    """Write new local preparation outputs; the 7B analysis is optional until complete."""
    output = output.resolve()
    inputs = [small_study, small_analysis, large_study]
    if large_analysis is not None:
        inputs.append(large_analysis)
    if (
        output.exists()
        or not output.is_relative_to(root.resolve() / "results")
        or any(output.is_relative_to(path.resolve()) for path in inputs)
    ):
        raise ValueError("Use a new results directory outside the saved study inputs")

    protocol = _read(protocol_path)
    if protocol["purpose"] != "offline_model_comparison" or set(protocol["models"]) != {
        "1.5B",
        "7B",
    }:
        raise ValueError("Select the declared two-model comparison protocol")

    sources = {str(protocol_path.resolve()): file_sha256(protocol_path)}
    small = frozen_cohort(small_study, protocol["models"]["1.5B"], protocol, sources)
    large = frozen_cohort(large_study, protocol["models"]["7B"], protocol, sources)
    match_cohorts(small, large)
    cohorts = {
        "1.5B": completed_cohort("1.5B", small, small_analysis, protocol, sources)
    }
    if large_analysis is not None:
        cohorts["7B"] = completed_cohort("7B", large, large_analysis, protocol, sources)

    rows = paired_speedups(
        [row for data in cohorts.values() for row in data["rows"]],
        protocol["baseline_condition"],
    )
    conditions = condition_summaries(rows)
    ratios = []
    if "7B" in cohorts:
        indexed = {(row["model"], row["condition_id"]): row for row in conditions}
        for size, width in SHAPES:
            identifier = f"s{size}-b{width}"
            ratios.append(
                dict(
                    condition_id=identifier,
                    large_to_small_median_job_ratio=indexed["7B", identifier][
                        "median_job_seconds"
                    ]
                    / indexed["1.5B", identifier]["median_job_seconds"],
                    interpretation="Descriptive ratio of separate cohort medians; not a paired timing effect",
                )
            )

    if any(file_sha256(Path(name)) != digest for name, digest in sources.items()):
        raise ValueError("Saved evidence changed during local preparation")

    report = dict(
        state="comparison_ready"
        if "7B" in cohorts
        else "waiting_for_completed_7b_analysis",
        measured_models=list(cohorts),
        verified_plans=list(protocol["models"]),
        accepted_timings=len(rows),
        runs=rows,
        conditions=conditions,
        cross_model_ratios=ratios,
        attempts={label: data["attempt_states"] for label, data in cohorts.items()},
        quality_verdicts={
            label: data["quality_verdict"] for label, data in cohorts.items()
        },
        interpretation=protocol["interpretation"],
        input_sha256=sources,
        analysis_source_sha256=file_sha256(Path(__file__)),
    )
    output.mkdir(parents=True)
    _csv(output / "runs.csv", rows)
    _csv(output / "conditions.csv", conditions)
    _csv(
        output / "driver-phases.csv",
        [row for data in cohorts.values() for row in data["phases"]],
    )
    _csv(
        output / "quality-comparisons.csv",
        [row for data in cohorts.values() for row in data["quality"]],
    )
    if ratios:
        _csv(output / "cross-model-ratios.csv", ratios)
    (output / "comparison.json").write_text(json.dumps(report, indent=2) + "\n")
    return report
