"""Read-only GPU identity and capacity-proof reuse checks for saved artifacts."""

from collections.abc import Sequence
from pathlib import Path
import re

from spark_llm_summarization.artifacts import file_sha256, read_json
from spark_llm_summarization.config import load_config
from spark_llm_summarization.experiments.calibration import (
    saved_software,
    validate_capacity,
)
from spark_llm_summarization.experiments.runner import (
    attempts_for,
    attempt_state,
    load_campaign,
)
from spark_llm_summarization.measurement.summary_validation import (
    _matching_controls,
    _stopped_copy,
    read_requirements,
)
from spark_llm_summarization.summarization.loading import validate_model_identity


_GPU_UUID = re.compile(
    r"GPU-[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
    r"[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)
_CAPACITY_CONTROLS = (
    "runtime",
    "model",
    "generation",
    "chunking",
    "merge",
    "prompts",
    "cache",
)


def _identity_map(records: list[dict], identity_field: str) -> dict[str, str]:
    identities = {}

    for record in records:
        host = record["task"]["host"]
        identity = record[identity_field]
        gpu_uuid = identity["gpu_uuid"]

        if not isinstance(host, str) or not host.strip():
            raise ValueError("Missing or empty worker host")

        if not isinstance(gpu_uuid, str) or not _GPU_UUID.fullmatch(gpu_uuid):
            raise ValueError(f"Invalid physical GPU UUID on {host}: {gpu_uuid!r}")

        if host in identities or gpu_uuid in identities.values():
            raise ValueError("Worker hosts and physical GPU UUIDs must be distinct")

        if "host" in identity and identity["host"] != host:
            raise ValueError(f"Task and {identity_field} hosts differ on {host}")

        addresses = record["task"].get("gpu_addresses")

        if addresses is not None and addresses != [gpu_uuid]:
            raise ValueError(f"Task GPU address differs from recorded UUID on {host}")

        identities[host] = gpu_uuid

    return identities


def saved_pool_identity(pool: dict, config: dict) -> dict[str, str]:
    """Require one consistent allocated/loaded physical GPU per requested worker."""
    allocation = _identity_map(pool["allocation"], "environment")
    replicas = _identity_map(pool["replicas"], "model_identity")

    if allocation != replicas:
        raise ValueError("Allocated and loaded worker GPU identities differ")

    if len(allocation) != config["execution"]["gpu_workers"]:
        raise ValueError("Recorded GPU count differs from requested worker count")

    if not set(allocation) <= set(config["spark"]["expected_hosts"]):
        raise ValueError("Recorded GPU hosts are outside the configured worker pool")

    for replica in pool["replicas"]:
        validate_model_identity(replica["model_identity"], config)

        if replica["model_identity"]["model_load_count"] != 1:
            raise ValueError("Recorded replica was not loaded exactly once")

    return allocation


def _input_hashes(paths: Sequence[Path]) -> dict[str, str]:
    return {str(path): file_sha256(path) for path in paths if path.is_file()}


def _load_record(
    directory: Path,
    *,
    capacity: bool = False,
    config_path: Path | None = None,
    pool_path: Path | None = None,
) -> tuple[dict, dict]:
    config_path = config_path or directory / "resolved-config.json"
    record_path = pool_path or directory / (
        "capacity.json" if capacity else "worker-pool.json"
    )
    paths = [config_path, record_path, directory / "source-hashes.json"]
    report = dict(directory=str(directory), status="passed", errors=[])
    data = {}

    try:
        config = load_config(config_path)
        record = read_json(record_path)
        pool = record["worker_pool"] if capacity else record
        identities = saved_pool_identity(pool, config)
        software = saved_software(directory)

        if capacity:
            if (directory / "failure.json").exists():
                raise ValueError("Capacity failure marker present")

            if record.get("kind") != "synthetic_maximum_capacity" or not record.get(
                "success"
            ):
                raise ValueError(
                    "Capacity proof is not a successful maximum-shape test"
                )

            validate_capacity(record, config)

            if _identity_map(record["workers"], "model_identity") != identities:
                raise ValueError("Capacity probe GPU identities differ from its pool")

        report["gpu_pool"] = identities
        data = dict(config=config, record=record, software=software, pool=identities)
    except (FileNotFoundError, KeyError) as error:
        report.update(status="missing_data", errors=[str(error)])
    except (ValueError, TypeError, OSError) as error:
        report.update(status="invalid_data", errors=[str(error)])

    report["input_sha256"] = _input_hashes(paths)
    return report, data


def _proof_compatibility(target: dict, proof: dict) -> list[str]:
    config, proof_config = target["config"], proof["config"]
    differences = [
        f"Different {name} controls"
        for name in _CAPACITY_CONTROLS
        if config[name] != proof_config[name]
    ]

    if config["execution"]["cpu_threads"] != proof_config["execution"]["cpu_threads"]:
        differences.append("Different execution.cpu_threads")

    if target["software"] != proof["software"]:
        differences.append("Different verified package/lockfile source identity")

    if config["batching"]["chunk_width"] not in proof["record"]["widths"]:
        differences.append("Requested tensor width was not tested by this proof")

    merge_width = config["batching"]["merge_width"]
    if merge_width > 1 and (
        merge_width not in proof["record"]["widths"]
        or merge_width > proof_config["batching"]["merge_width"]
    ):
        differences.append("Requested merge tensor width was not tested by this proof")

    if (
        config["batching"]["chunk_width"] > 1
        and proof["record"].get("format_version", 1) < 2
    ):
        differences.append("Proof lacks padded-batch capacity evidence")

    return differences


def _check_coverage(target: dict, proofs: list[tuple[dict, dict]]) -> dict:
    covered = set()
    identity_covered = set()
    changed_identity = set()
    comparisons = []

    for proof_report, proof in proofs:
        comparison = dict(directory=proof_report["directory"])

        if not proof:
            comparison.update(
                status=proof_report["status"], errors=proof_report["errors"]
            )
            comparisons.append(comparison)
            continue

        differences = _proof_compatibility(target, proof)
        matched = sorted(
            host
            for host, gpu_uuid in target["pool"].items()
            if proof["pool"].get(host) == gpu_uuid
        )
        mismatched = sorted(
            host
            for host, gpu_uuid in target["pool"].items()
            if host in proof["pool"] and proof["pool"][host] != gpu_uuid
        )
        identity_covered.update(matched)
        status = "incompatible" if differences else "compatible"

        if mismatched:
            status = "mismatch"
            changed_identity.update(mismatched)

        comparison.update(
            status=status,
            errors=differences,
            identity_matching_hosts=matched,
            identity_mismatching_hosts=mismatched,
        )

        if not differences:
            covered.update(matched)

        comparisons.append(comparison)

    missing = sorted(set(target["pool"]) - covered)
    status = "unproven" if missing else "passed"

    if set(missing) & changed_identity:
        status = "mismatch"

    return dict(
        status=status,
        physical_identity_success=not (set(target["pool"]) - identity_covered),
        capacity_compatibility_success=not missing,
        capacity_proven_hosts=sorted(covered),
        unproven_hosts=missing,
        proof_comparisons=comparisons,
    )


def _check_matched_pool(left: dict, right: dict) -> dict:
    if not left or not right:
        return dict(status="missing_data", errors=["A partner has no valid saved pool"])

    smaller, larger = sorted((left["pool"], right["pool"]), key=len)
    matches = all(larger.get(host) == gpu_uuid for host, gpu_uuid in smaller.items())

    return dict(
        status="passed" if matches else "mismatch",
        errors=[] if matches else ["Partner GPU pools are not identical or nested"],
        relationship=("identical" if len(smaller) == len(larger) else "proven_subset")
        if matches
        else "not_nested",
    )


def review_gpu_identity(
    run_directories: Sequence[str | Path],
    capacity_directories: Sequence[str | Path],
    *,
    matched_pairs: Sequence[tuple[str | Path, str | Path]] = (),
    prelaunch: tuple[str | Path, str | Path, str | Path] | None = None,
) -> dict:
    """Check saved pools without changing acceptance records or contacting workers.

    Each proof/run directory uses its original resolved configuration and verified
    source snapshot. Optional prelaunch input is (config, worker pool, source
    snapshot directory); it checks those saved inputs, not current GPU availability.
    Explicit partner pairs must use identical pools, or nested pools when p differs.
    """
    if not capacity_directories:
        raise ValueError("At least one capacity proof is required")

    directories = {Path(path).resolve() for path in run_directories}
    pairs = [
        (Path(left).resolve(), Path(right).resolve()) for left, right in matched_pairs
    ]
    directories.update(path for pair in pairs for path in pair)

    proofs = [
        _load_record(Path(path).resolve(), capacity=True)
        for path in capacity_directories
    ]
    loaded = {path: _load_record(path) for path in sorted(directories)}
    run_reports = []

    for report, data in loaded.values():
        if data:
            report.update(_check_coverage(data, proofs))

        run_reports.append(report)

    planned_report = None

    if prelaunch is not None:
        config_path, pool_path, source_directory = (
            Path(path).resolve() for path in prelaunch
        )
        planned_report, planned_data = _load_record(
            source_directory, config_path=config_path, pool_path=pool_path
        )

        if planned_data:
            planned_report.update(_check_coverage(planned_data, proofs))

        planned_report["scope"] = "saved_prelaunch_snapshot"

    partner_reports = [
        dict(
            left=str(left),
            right=str(right),
            **_check_matched_pool(loaded[left][1], loaded[right][1]),
        )
        for left, right in pairs
    ]
    checks = [report for report, _ in proofs] + run_reports + partner_reports
    target_reports = list(run_reports)

    if planned_report is not None:
        checks.append(planned_report)
        target_reports.append(planned_report)

    valid_proofs = all(report["status"] == "passed" for report, _ in proofs)
    physical_identity_success = (
        bool(target_reports)
        and valid_proofs
        and all(
            report.get("physical_identity_success", False) for report in target_reports
        )
        and all(report["status"] == "passed" for report in partner_reports)
    )
    capacity_compatibility_success = (
        bool(target_reports)
        and valid_proofs
        and all(
            report.get("capacity_compatibility_success", False)
            for report in target_reports
        )
    )

    return dict(
        format_version=1,
        success=bool(target_reports)
        and all(report["status"] == "passed" for report in checks),
        physical_identity_success=physical_identity_success,
        capacity_compatibility_success=capacity_compatibility_success,
        capacity_proofs=[report for report, _ in proofs],
        runs=run_reports,
        matched_pairs=partner_reports,
        prelaunch=planned_report,
        interpretation=(
            "Saved host/UUID identity and exact capacity-proof compatibility only. "
            "This does not establish current availability, new capacity, benchmark "
            "correctness or output quality, and does not alter historical acceptance."
        ),
    )


def _accepted_campaign_result(
    campaign: Path, plan: dict, condition: dict, attempt: Path
) -> Path:
    result = attempt / "result"
    accepted = read_json(result / "accepted.json")

    if (
        accepted.get("success") is not True
        or read_json(result / "analysis-complete.json").get("success") is not True
    ):
        raise ValueError("Completed attempt has no successful pipeline acceptance")

    if any(
        (result / name).exists() for name in ("failure.json", "analysis-failure.json")
    ):
        raise ValueError("Completed attempt retains a pipeline failure marker")

    if (
        accepted["mode"] != plan["purpose"]
        or accepted["manifest_sha256"] != condition["manifest_sha256"]
    ):
        raise ValueError("Accepted run purpose/manifest differs from frozen condition")

    if read_json(result / "resolved-config.json") != read_json(
        campaign / condition["config"]
    ):
        raise ValueError("Run resolved configuration differs from frozen condition")

    expected_source = {
        name.removeprefix("source/"): checksum
        for name, checksum in plan["files"].items()
        if name.startswith("source/src/")
    }
    actual_source = {
        name: checksum
        for name, checksum in read_json(result / "source-hashes.json").items()
        if name.startswith("src/")
    }

    if not expected_source or actual_source != expected_source:
        raise ValueError("Run package source differs from the frozen campaign")

    return result


def review_campaign_gpu_identity(
    campaign: str | Path,
    requirements_path: str | Path,
    capacity_directories: Sequence[str | Path],
) -> dict:
    """Check available accepted pools from a stopped copy without reanalyzing traces.

    Latest attempts follow the runner's success/exclusion rules. Acceptance markers
    and frozen configurations are checked, but timing, traces and ROUGE are not
    recomputed. Missing runs/partners prevent an overall complete review pass.
    Physical identity and proof compatibility describe only available accepted data.
    """
    campaign = Path(campaign).resolve()
    requirements_path = Path(requirements_path).resolve()

    with _stopped_copy(campaign):
        plan = load_campaign(campaign)
        requirements, _ = read_requirements(requirements_path, plan)
        conditions = {condition["id"]: condition for condition in plan["conditions"]}
        order = {run["run_id"]: run for run in plan["order"]}

        if len(conditions) != len(plan["conditions"]) or len(order) != len(
            plan["order"]
        ):
            raise ValueError(
                "Frozen campaign has duplicate condition or run identifiers"
            )

        for left, right in requirements["comparisons"]:
            if left not in order or right not in order:
                raise ValueError("Required partner is absent from the frozen run order")

            if order[left]["repetition"] != order[right]["repetition"]:
                raise ValueError("Required partners have different repetitions")

            _matching_controls(
                order[left], order[right], plan, lambda name: read_json(campaign / name)
            )

        input_paths = [
            campaign / "plan.json",
            campaign / "plan.sha256",
            requirements_path,
        ]
        runs, states = {}, []

        for run in plan["order"]:
            attempts = attempts_for(campaign, run["run_id"])
            state = attempt_state(attempts[-1]) if attempts else "pending"
            record = dict(run_id=run["run_id"], state=state)

            if attempts:
                input_paths.append(attempts[-1] / "status.json")

            if state == "success":
                try:
                    result = _accepted_campaign_result(
                        campaign, plan, conditions[run["condition_id"]], attempts[-1]
                    )
                    runs[run["run_id"]] = result
                    input_paths.extend(
                        result / name
                        for name in (
                            "accepted.json",
                            "analysis-complete.json",
                            "resolved-config.json",
                            "worker-pool.json",
                            "source-hashes.json",
                        )
                    )
                except (ValueError, KeyError, TypeError, OSError) as error:
                    record.update(state="invalid", error=str(error))

            states.append(record)

        available_pairs, missing_pairs = [], []

        for left, right in requirements["comparisons"]:
            if left in runs and right in runs:
                available_pairs.append((left, right))
            else:
                missing_pairs.append([left, right])

        input_hashes = _input_hashes(input_paths)
        report = review_gpu_identity(
            list(runs.values()),
            capacity_directories,
            matched_pairs=[
                (runs[left], runs[right]) for left, right in available_pairs
            ],
        )
        complete = len(runs) == len(order) and not missing_pairs
        report["success"] = report["success"] and complete
        report["coverage_complete"] = complete
        report["campaign"] = dict(
            directory=str(campaign),
            campaign_id=plan["campaign_id"],
            planned_runs=len(order),
            available_runs=len(runs),
            missing_runs=len(order) - len(runs),
            run_states=states,
            planned_pairs=len(requirements["comparisons"]),
            available_pair_count=len(available_pairs),
            missing_pair_count=len(missing_pairs),
            available_pairs=[list(pair) for pair in available_pairs],
            missing_pairs=missing_pairs,
            input_sha256=input_hashes,
            validation_scope="Existing successful acceptance markers, frozen configurations and package source; no trace, timing or ROUGE recomputation",
        )

        if _input_hashes(input_paths) != input_hashes:
            raise ValueError("Saved campaign inputs changed during GPU identity review")

        load_campaign(campaign)
        return report
