"""Read-only calibration evidence and exact-match complete-job budget estimates."""

from collections import Counter, defaultdict
from copy import deepcopy
import hashlib
from pathlib import Path
import statistics

from spark_llm_summarization.artifacts import fingerprint, read_json
from spark_llm_summarization.experiments.runner import load_campaign
from spark_llm_summarization.measurement.metrics import build_metrics
from spark_llm_summarization.measurement.quality import (
    saved_quality_inputs,
    score_summaries,
)
from spark_llm_summarization.measurement.traces import read_events


def software_signature(hashes):
    software = {}
    for name, digest in hashes.items():
        relative = name.removeprefix("source/")

        if relative.startswith("src/") or relative in {
            "uv.lock",
            "pyproject.toml",
            ".python-version",
        }:
            software[relative] = digest

    return software


def saved_software(directory):
    directory = Path(directory)
    software = software_signature(read_json(directory / "source-hashes.json"))

    if not software:
        raise ValueError("Missing saved package/lockfile identity")

    for name, digest in software.items():
        if (
            hashlib.sha256((directory / "source" / name).read_bytes()).hexdigest()
            != digest
        ):
            raise ValueError("Saved source snapshot changed")

    return software


def controls(config):
    config = deepcopy(config)
    config["execution"].setdefault("scheduling_mode", "document_owned")

    return config


def budget_key(manifest_sha, config, software):
    return fingerprint(
        dict(manifest=manifest_sha, config=controls(config), software=software)
    )


def summarize_costs(samples, *, count, p, reserve_fraction):
    values = [sample["job_seconds"] for sample in samples]
    extras = [
        sample["launcher_extra_seconds"]
        for sample in samples
        if sample["launcher_extra_seconds"] is not None
    ]

    if not values:
        return dict(known=False, reason="No exact matching complete-job pilot")

    median = statistics.median(values)
    extra = statistics.median(extras) if len(extras) == len(samples) else None
    reservation = None

    if extra is not None:
        reservation = count * p * (median + extra) * (1 + reserve_fraction) / 3600

    return dict(
        known=True,
        pilots=len(samples),
        planned_runs=count,
        complete_job_median_seconds=median,
        observed_range_seconds=[min(values), max(values)],
        planned_complete_job_seconds=count * median,
        planned_job_gpu_hours=count * p * median / 3600,
        launcher_extra_median_seconds=extra,
        nominal_reservation_gpu_hours=reservation,
        reserve_fraction=reserve_fraction,
        interpretation="Complete-job time already includes initialization and warmup. Extra launcher time includes submission/shutdown/analysis. Reservation GPU-hours are a planning allowance, not measured GPU busy time.",
    )


def validate_capacity(proof, config):
    """Validate each proof's original ladder and required padding evidence."""
    from spark_llm_summarization.experiments.capacity import (
        capacity_cases,
        validate_capacity_widths,
    )
    from spark_llm_summarization.summarization.loading import validate_model_identity

    version = proof.get("format_version", 1)
    validate_capacity_widths(proof["widths"], format_version=version)
    if config.get("batching", {}).get("merge_width", 1) > 1 and version < 6:
        raise ValueError("Capacity proof predates batched merge shapes")

    workers = proof["workers"]
    pool = {
        row["task"]["host"]: row["model_identity"]
        for row in proof["worker_pool"]["replicas"]
    }

    if len(workers) != config["execution"]["gpu_workers"] or len(
        {row["task"]["host"] for row in workers}
    ) != len(workers):
        raise ValueError("Capacity worker coverage differs")

    for row in workers:
        identity, host = row["model_identity"], row["task"]["host"]
        validate_model_identity(identity, config)

        if (
            identity != pool.get(host)
            or identity["model_load_count"] != 1
            or identity["pid"] != row["task"]["pid"]
        ):
            raise ValueError("Capacity model/process reuse differs")

        records = {
            (record["kind"], record["width"]): record for record in row["records"]
        }
        if version == 1:
            chunk_limit = config["chunking"]["max_source_tokens"]
            cases = {
                ("chunk_batch", width): (chunk_limit,) * width
                for width in proof["widths"]
            }
            cases["longest_merge", 1] = (config["merge"]["max_source_tokens"],)
        else:
            cases = {
                (kind, len(lengths)): lengths
                for kind, lengths in capacity_cases(config, proof["widths"])
            }

        if len(records) != len(row["records"]) or set(records) != set(cases):
            raise ValueError("Capacity records incomplete")

        for (kind, width), record in records.items():
            stage = "merge" if "merge" in kind else "chunk"
            payload_lengths = cases[kind, width]
            wrapper = row["formatter"]["wrapper_tokens"][stage]
            input_lengths = [length + wrapper for length in payload_lengths]

            if version >= 2 and record.get("payload_source_tokens") != list(
                payload_lengths
            ):
                raise ValueError("Capacity payload shape differs")

            if len(record["measurements"]) != width:
                raise ValueError("Capacity tensor width differs")

            for measurement, input_tokens in zip(record["measurements"], input_lengths):
                if (
                    measurement["stage"] != stage
                    or measurement["input_tokens"] != input_tokens
                    or measurement["generated_tokens"]
                    != config["generation"]["max_new_tokens"]
                ):
                    raise ValueError("Capacity test did not cover maximum input/output")

            requests = [
                event
                for event in record["events"]
                if event["event"] == "request_prepared"
            ]

            if len(requests) != width or any(
                event["batch_width"] != width for event in requests
            ):
                raise ValueError("No actual tensor-width evidence")

            if version >= 2:
                for request, payload, input_tokens in zip(
                    requests, payload_lengths, input_lengths
                ):
                    if (
                        request.get("stage") != stage
                        or request.get("payload_input_tokens") != payload
                        or request.get("input_tokens") != input_tokens
                        or request.get("padding_tokens")
                        != max(input_lengths) - input_tokens
                    ):
                        raise ValueError("Capacity request/padding evidence differs")

            finishes = [
                event
                for event in record["events"]
                if event["event"] == "gpu_execution_finished"
            ]

            if len(finishes) != width:
                raise ValueError("Capacity memory/execution evidence missing")

            if any(
                event["peak_allocated_bytes"] <= 0
                or event["peak_reserved_bytes"] < event["peak_allocated_bytes"]
                for event in finishes
            ):
                raise ValueError("Capacity memory/execution evidence missing")

    return True


def calibration_report(
    runs, *, campaign=None, capacity_proofs=(), reserve_fraction=0.2
):
    """Validate saved pilots and capacity proofs without running inference.

    Return accepted/rejected evidence and, when a campaign is supplied,
    exact-match budget estimates and per-condition capacity coverage.
    """
    if not 0 <= reserve_fraction <= 1:
        raise ValueError("Declare a reserve fraction between zero and one")

    evidence, invalid = [], []
    samples, seen = defaultdict(list), set()

    for directory in runs:
        directory = Path(directory).resolve()
        try:
            accepted = read_json(directory / "accepted.json")
            config = read_json(directory / "resolved-config.json")

            if (
                not accepted["success"]
                or not read_json(directory / "analysis-complete.json")["success"]
            ):
                raise ValueError("Run was not completely accepted/analyzed")

            if any(
                (directory / name).exists()
                for name in ("failure.json", "analysis-failure.json")
            ):
                raise ValueError("Failure marker present")

            if (directory.parent / "exclusion.json").exists():
                raise ValueError("Attempt was excluded")

            status_path = directory.parent / "status.json"
            status = read_json(status_path) if status_path.exists() else {}

            if status and not status["success"]:
                raise ValueError("Attempt controller did not accept the run")

            metrics = build_metrics(directory)
            corpus, summaries = saved_quality_inputs(directory)
            quality = score_summaries(corpus, summaries)

            software = saved_software(directory)
            pool = read_json(directory / "worker-pool.json")
            width = config["batching"]["chunk_width"]
            hosts = {row["task"]["host"] for row in pool["replicas"]}

            session = read_json(directory / "raw/session.json")
            session["directory"] = str(directory / "raw")

            if session["run_id"] in seen:
                raise ValueError("Duplicate pilot run ID")

            seen.add(session["run_id"])

            chunk_batches = {}
            for row in read_events(session):
                if (
                    row["event"] == "call_completed"
                    and row["statistics"]["stage"] == "chunk"
                ):
                    chunk_batches[row["batch_id"]] = row

            realized = Counter(
                row["statistics"]["batch_width"] for row in chunk_batches.values()
            )
            proven = {
                host: any(
                    row["host"] == host and row["statistics"]["batch_width"] == width
                    for row in chunk_batches.values()
                )
                for host in hosts
            }

            extra = None

            if "launcher_elapsed_seconds" in status:
                extra = max(
                    0,
                    status["launcher_elapsed_seconds"]
                    - metrics["complete_job_seconds"],
                )

            key = budget_key(accepted["manifest_sha256"], config, software)
            samples[key].append(
                dict(
                    job_seconds=metrics["complete_job_seconds"],
                    launcher_extra_seconds=extra,
                    manifest_value_sha=fingerprint(
                        read_json(directory / "input-manifest.json")
                    ),
                )
            )
            evidence.append(
                dict(
                    directory=str(directory),
                    manifest_sha256=accepted["manifest_sha256"],
                    mode=accepted["mode"],
                    budget_key=key,
                    gpu_workers=config["execution"]["gpu_workers"],
                    partitions=config["execution"]["partitions"],
                    policy=config["execution"]["partition_policy"],
                    requested_chunk_width=width,
                    chunk_batch_widths=dict(realized),
                    full_width_observed_by_host=proven,
                    partial_chunk_batches=sum(
                        count
                        for batch_width, count in realized.items()
                        if batch_width < width
                    ),
                    complete_job_seconds=metrics["complete_job_seconds"],
                    startup=metrics["driver_phases"].get(
                        "allocation_model_initialization_and_warmup"
                    ),
                    work=metrics["work"],
                    workers=metrics["workers"],
                    rouge_l_f1=quality["mean"]["fmeasure"],
                    human_review_status=quality["human_review_status"],
                )
            )
        except (ValueError, KeyError, OSError, TypeError, ArithmeticError) as exc:
            invalid.append(dict(directory=str(directory), error=str(exc)))

    capacities = []

    for directory in capacity_proofs:
        directory = Path(directory).resolve()
        proof = read_json(directory / "capacity.json")
        config = read_json(directory / "resolved-config.json")

        if (directory / "failure.json").exists():
            raise ValueError("Capacity failure marker present")

        if proof.get("kind") != "synthetic_maximum_capacity" or not proof.get(
            "success"
        ):
            raise ValueError("Invalid capacity proof")

        validate_capacity(proof, config)
        capacities.append(
            dict(
                directory=str(directory),
                hosts=sorted(row["task"]["host"] for row in proof["workers"]),
                widths=proof["widths"],
                padded_batches_checked=(
                    proof.get("format_version", 1) >= 2
                    and any(width > 1 for width in proof["widths"])
                ),
                config=config,
                software=saved_software(directory),
            )
        )

    estimates, missing, coverage = [], [], []

    if campaign is not None:
        campaign = Path(campaign).resolve()
        plan = load_campaign(campaign)
        software = software_signature(plan["files"])
        for condition in plan["conditions"]:
            config = read_json(campaign / condition["config"])
            key = budget_key(condition["manifest_sha256"], config, software)
            count = sum(row["condition_id"] == condition["id"] for row in plan["order"])
            manifest_sha = fingerprint(read_json(campaign / condition["manifest"]))
            matching = [
                sample
                for sample in samples[key]
                if sample["manifest_value_sha"] == manifest_sha
            ]
            estimate = summarize_costs(
                matching,
                count=count,
                p=condition["gpu_workers"],
                reserve_fraction=reserve_fraction,
            )
            estimate["condition_id"] = condition["id"]
            estimates.append(estimate)

            if not estimate["known"]:
                missing.append(condition["id"])

            compatible = set()
            padded = set()
            scientific_controls = (
                "runtime",
                "model",
                "generation",
                "chunking",
                "merge",
                "prompts",
                "cache",
            )
            for proof in capacities:
                same_runtime = proof["software"] == software
                same_threads = (
                    proof["config"]["execution"]["cpu_threads"]
                    == config["execution"]["cpu_threads"]
                )
                same_inference = all(
                    proof["config"][name] == config[name]
                    for name in scientific_controls
                )
                merge_width = config["batching"]["merge_width"]
                width_proven = (
                    config["batching"]["chunk_width"] in proof["widths"]
                    and merge_width in proof["widths"]
                    and merge_width <= proof["config"]["batching"]["merge_width"]
                )

                if same_runtime and same_threads and same_inference and width_proven:
                    compatible.update(proof["hosts"])
                    if proof["padded_batches_checked"]:
                        padded.update(proof["hosts"])

            expected = set(config["spark"]["expected_hosts"])
            needs_padding = config["batching"]["chunk_width"] > 1
            covered = padded if needs_padding else compatible
            coverage.append(
                dict(
                    condition_id=condition["id"],
                    capacity_proven_hosts=sorted(covered),
                    missing_configured_hosts=sorted(expected - covered),
                    uniform_capacity_proven_hosts=sorted(compatible),
                    padded_batch_proven_hosts=sorted(padded) if needs_padding else [],
                    missing_padded_batch_hosts=sorted(expected - padded)
                    if needs_padding
                    else [],
                )
            )

    return dict(
        format_version=1,
        runs=evidence,
        rejected_runs=invalid,
        capacity=capacities,
        estimates=estimates,
        budget_complete=bool(estimates) and not missing,
        missing_pilot_conditions=missing,
        capacity_coverage=coverage,
        known_planned_job_gpu_hours=sum(
            estimate["planned_job_gpu_hours"]
            for estimate in estimates
            if estimate["known"]
        ),
        interpretation=[
            "No inference-time or cross-workload extrapolation fills missing pilots.",
            "Occupancy evidence does not replace maximum-input/output capacity tests on every required GPU.",
            "Capacity diagnostics are synthetic forced-cap work and never supply complete-job budget estimates.",
            "No configuration is selected automatically from these diagnostics. Freeze settings before measured comparisons.",
        ],
    )
