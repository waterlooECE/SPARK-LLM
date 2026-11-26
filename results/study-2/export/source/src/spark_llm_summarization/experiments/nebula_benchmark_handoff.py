"""Wait for the selected 14B screen, finish admission, then run its matched cohort."""

from copy import deepcopy
from datetime import datetime, timezone
import fcntl
import os
from pathlib import Path
import subprocess
import time

from ..artifacts import file_sha256, read_json, write_new
from ..execution.queued_job import publish
from .bundles import result_file_signatures, verify_bundle
from .calibration import software_signature
from .catalog import load_catalog, load_personal_settings, resolve_study, study_settings
from .gpu_identity import review_gpu_identity
from .nebula_admission import admission_inputs, require_admission, run_admission
from .nebula_benchmark_recovery import verify_completed_study
from .nebula_followup import predecessors_complete, resource_decision, resource_snapshot
from .queue_controller import prepare_queue_controller
from .preparation import load_instances
from .runner import attempts_for, attempt_state, load_campaign, validate_attempt
from .study_session import session_active, session_status


def _held(path: Path) -> bool:
    if not path.is_file():
        return False

    with path.open("r") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
    return False


def _check(path: Path, expected: str) -> None:
    if file_sha256(path) != expected:
        raise ValueError(f"Bound handoff input changed: {path}")


def _model_independent(config: dict) -> dict:
    config = deepcopy(config)
    for name in ["name", "revision"]:
        config["model"].pop(name)
    return config


def verify_controller_source(plan: dict) -> None:
    """Keep the continuation controller separate and checksum-bound."""
    root = Path(plan["controller_root"])
    manifest = Path(plan["controller_manifest"])
    _check(manifest, plan["controller_manifest_sha256"])
    for name, expected in read_json(manifest).items():
        path = root / name
        if Path(name).is_absolute() or not path.resolve().is_relative_to(
            root.resolve()
        ):
            raise ValueError("Controller source path escapes its captured directory")
        _check(path, expected)


def verify_workflow_binding(plan: dict) -> None:
    """Require the new study/checkpoint paths and disabled uploads/cleanup."""
    root = Path(plan["controller_root"])
    instances = load_instances(root, load_catalog(root))
    profile = instances[plan["study"]["id"]]
    settings = study_settings(profile, load_personal_settings(root, root / ".env"))
    resolved = resolve_study(root, profile, settings)
    if (
        resolved.remote_study != str(Path(plan["remote_root"]) / profile.id)
        or resolved.local_study != Path(plan["checkpoint_root"]) / profile.id
        or settings.get("RESULTS_REMOTE")
        or settings.get("RESULTS_CLEANUP")
        or settings.get("RESULTS_UPLOAD_MODE") not in (None, "", "sync")
    ):
        raise ValueError("Benchmark workflow paths or upload/cleanup settings changed")


def validate_handoff(plan: dict) -> dict:
    """Verify all eleven controls, ordered sources and separate inference source."""
    if (
        plan.get("format_version") != 1
        or plan.get("cloud_backups") is not False
        or plan.get("total_benchmark_runs") != 33
        or plan.get("automatic_experiment_retries") != 0
        or plan["model"]["name"] != "Qwen/Qwen2.5-14B-Instruct"
    ):
        raise ValueError("Handoff differs from the authorized 14B benchmark")

    verify_controller_source(plan)
    verify_workflow_binding(plan)
    item = plan["study"]
    study = Path(plan["remote_root"]) / item["id"]
    campaign = study / "input-shape"
    _check(campaign / "plan.json", item["plan_sha256"])
    _check(
        study / "checks/input-shape-required-pairs.json", item["requirements_sha256"]
    )
    frozen, _ = admission_inputs(study)
    if frozen["campaign_id"] != item["campaign_id"] or frozen["repetitions"] != 3:
        raise ValueError("The selected benchmark campaign identity differs")

    pilot = plan["pilot"]
    old = Path(pilot["operation"])
    _check(old / "plan.json", pilot["plan_sha256"])
    parent = read_json(old / "plan.json")
    screen = Path(parent["screen"])
    _check(screen / "screen-plan.json", parent["screen_plan_sha256"])
    screen_plan = read_json(screen / "screen-plan.json")
    group = screen_plan["groups"][0]
    original = screen / "groups" / group["id"]
    _check(original / "plan.json", group["plan_sha256"])
    original_plan = load_campaign(original)
    if parent["model"] != plan["model"] or screen_plan["expected_pilots"] != 3:
        raise ValueError("The bound pilot screen uses different model controls")
    if software_signature(frozen["files"]) != software_signature(
        original_plan["files"]
    ):
        raise ValueError("The benchmark changed the validated inference source")

    conditions = {row["id"]: row for row in frozen["conditions"]}
    for reference in plan["reference_studies"]:
        baseline = Path(reference["directory"]) / "input-shape"
        _check(baseline / "plan.json", reference["plan_sha256"])
        previous = load_campaign(baseline)
        if (
            previous["run_order_seed"] != frozen["run_order_seed"]
            or previous["repetitions"] != frozen["repetitions"]
            or {row["id"] for row in previous["conditions"]} != set(conditions)
            or previous["comparisons"] != frozen["comparisons"]
        ):
            raise ValueError("The benchmark changed the matched design or order rule")

        for before in previous["conditions"]:
            after = conditions[before["id"]]
            first = read_json(baseline / before["config"])
            second = read_json(campaign / after["config"])
            if (
                second["model"] != plan["model"]
                or _model_independent(first) != _model_independent(second)
                or read_json(baseline / before["manifest"])["documents"]
                != read_json(campaign / after["manifest"])["documents"]
                or after["document_count"] != 500
            ):
                raise ValueError(
                    f"Matched model controls or sources differ: {before['id']}"
                )

    if len(plan["reference_studies"]) != 2 or len(conditions) != 11:
        raise ValueError(
            "Both smaller-model references and eleven settings are required"
        )

    return dict(
        study=study,
        campaign=campaign,
        frozen=frozen,
        pilot=old,
        screen=screen,
        original=original,
        original_plan=original_plan,
    )


def pilot_state(binding: dict) -> str:
    """An active predecessor waits; failure, pause or an uncertain outcome blocks."""
    status = read_json(binding["pilot"] / "status.json")
    if status["state"] in {"failed", "paused"}:
        raise RuntimeError("The selected pilot screen stopped and needs review")
    locked = _held(binding["pilot"] / "operation.lock")
    if status["state"] != "complete":
        if not locked:
            raise RuntimeError(
                "Pilot outcome is uncertain: its coordinator is inactive"
            )
        return "waiting_for_pilots"

    if locked or _held(binding["screen"] / "control/output-budget.lock"):
        return "waiting_for_pilot_shutdown"
    return "complete"


def verify_pilots(binding: dict) -> dict:
    """Require accepted inference, postprocessing, physical identity and archive hashes."""
    if pilot_state(binding) != "complete":
        raise ValueError("The pilot screen is still active")

    screen = binding["screen"]
    status = read_json(screen / "status.json")
    if status["state"] != "complete" or status["completed_pilots"] != 3:
        raise ValueError("The screen lacks all three completed pilots")

    original, frozen = binding["original"], binding["original_plan"]
    group_id = original.name
    capacities = {
        f"capacity-s{size}": screen / "capacity" / group_id / f"s{size}" / "result"
        for size in [2048, 30720]
    }
    reuse = dict(capacities)
    results = []
    for run in frozen["order"]:
        condition = next(
            row for row in frozen["conditions"] if row["id"] == run["condition_id"]
        )
        attempts = attempts_for(original, run["run_id"])
        if not attempts or attempt_state(attempts[-1]) != "success":
            raise ValueError("A selected pilot lacks an accepted successful attempt")
        validate_attempt(original, frozen, condition, attempts[-1])
        result = attempts[-1] / "result"
        reuse["pilot-" + condition["id"]] = result
        results.append(result)

    identity = review_gpu_identity(results, list(capacities.values()))
    if (
        not identity["physical_identity_success"]
        or not identity["capacity_compatibility_success"]
    ):
        raise ValueError("Pilot GPU identity or exact capacity evidence differs")

    analysis = screen / "analysis" / group_id
    quality = read_json(analysis / "quality/quality-report.json")
    endings = read_json(analysis / "endings/screen.json")
    if (
        quality["campaign_id"] != frozen["campaign_id"]
        or quality["campaign_complete"] is not True
        or quality["unscored_runs"]
        or len(quality["runs"]) != 3
        or endings["campaign_id"] != frozen["campaign_id"]
        or endings["screened_condition_document_pairs"] != 72
    ):
        raise ValueError("Pilot output postprocessing is incomplete")

    provenance = read_json(analysis / "quality/provenance.json")
    for name, expected in provenance["input_files"].items():
        _check(original / name, expected)
    for name, expected in provenance["output_files"].items():
        _check(analysis / "quality" / name, expected)
    for name, expected in endings["input_files"].items():
        _check(original / name, expected)
    for name, expected in endings["output_files"].items():
        _check(analysis / "endings" / name, expected)

    if len(status["archives"]) != 6:
        raise ValueError("The completed screen lacks its six result archives")
    for archive in status["archives"]:
        relative = Path(archive["source"])
        if relative.is_absolute() or ".." in relative.parts:
            raise ValueError("A pilot archive points outside its screen")
        path = screen / "bundles" / archive["name"]
        _check(path, archive["sha256"])
        verify_bundle(path, directory=screen / relative)

    hashes = {}
    for directory in [original, analysis, *capacities.values()]:
        for name in result_file_signatures(directory):
            path = directory / name
            hashes[str(path)] = file_sha256(path)
    return dict(
        reuse={name: str(path) for name, path in reuse.items()},
        accepted_evidence_sha256=hashes,
        factual_consistency=quality["factual_consistency"],
    )


def _verify_saved_pilots(receipt: dict) -> None:
    for name, expected in receipt["accepted_evidence_sha256"].items():
        _check(Path(name), expected)


def _wait_resources(plan: dict, phase) -> None:
    while True:
        snapshot = resource_snapshot(Path(plan["model_cache"]))
        resources = resource_decision(
            plan, snapshot, plan["benchmark_storage_allowance_bytes"]
        )
        phase(
            "resource_check" if resources["ready"] else "waiting_for_resources",
            resources=resources,
        )
        if resources["ready"]:
            return
        time.sleep(plan["poll_seconds"])


def _run_benchmark(plan: dict, operation: Path, phase) -> None:
    verify_workflow_binding(plan)
    item = plan["study"]
    checkpoint = Path(plan["checkpoint_root"]) / item["id"]
    existing = session_status(checkpoint)
    if existing is None:
        study = Path(plan["remote_root"]) / item["id"]
        if any((study / "input-shape/attempts").glob("*/attempt-*")):
            raise ValueError("Benchmark attempts exist without a resolved workflow")
        for path in study.rglob("queue/submission.json"):
            finish = path.parent / "finish.json"
            if not finish.is_file():
                raise ValueError("An accepted study queue task has no resolved outcome")
            terminal = read_json(finish)
            if terminal.get("exit_code") != 0 or not terminal.get("cleanup_complete"):
                raise ValueError(
                    "A study queue outcome needs review before benchmark launch"
                )
        intent = operation / "benchmark-launch-intent.json"
        if intent.exists():
            raise ValueError("A previous benchmark launch needs reconciliation")
        write_new(
            intent,
            dict(
                campaign_id=item["campaign_id"],
                recorded_utc=datetime.now(timezone.utc).isoformat(),
            ),
        )
        controller = Path(plan["controller_root"])
        command = [
            plan["driver_python"],
            str(controller / "scripts/study.py"),
            "resume",
            item["id"],
            "--on-server",
            "--analyze",
            "--foreground",
        ]
        phase("benchmark_workflow", command=command)
        with (operation / "benchmark-workflow.log").open("xb") as stream:
            result = subprocess.run(
                command,
                cwd=controller,
                env=dict(
                    os.environ,
                    PYTHONPATH=str(controller / "src"),
                    PYTHONUNBUFFERED="1",
                    PYTHONDONTWRITEBYTECODE="1",
                ),
                stdin=subprocess.DEVNULL,
                stdout=stream,
                stderr=subprocess.STDOUT,
                check=False,
            )
        if result.returncode not in (0, 3):
            raise RuntimeError(
                f"Benchmark workflow failed with exit {result.returncode}"
            )
    else:
        phase("monitoring_existing_benchmark")
        while session_active(checkpoint):
            time.sleep(plan["poll_seconds"])

    verify_completed_study(plan, operation, item)


def run_handoff(plan_path: Path, *, check_only: bool = False) -> dict:
    """Start one guarded continuation; never infer success from a backup or retry failures."""
    plan_path = plan_path.resolve()
    operation = plan_path.parent
    plan = read_json(plan_path)
    binding = validate_handoff(plan)
    state = pilot_state(binding)
    if check_only:
        return dict(bindings_verified=True, pilot_state=state, benchmark_runs=33)

    status = dict(state="running", cloud_backups=False, total_benchmark_runs=33)

    def phase(name, **fields):
        status.update(
            phase=name, updated_utc=datetime.now(timezone.utc).isoformat(), **fields
        )
        publish(operation / "status.json", status)

    with (operation / "operation.lock").open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        previous = operation / "status.json"
        if previous.is_file() and read_json(previous).get("state") == "failed":
            raise ValueError(
                "The failed handoff needs reviewed recovery; no automatic retry"
            )
        try:
            while state != "complete":
                phase(state)
                time.sleep(plan["poll_seconds"])
                state = pilot_state(binding)

            phase("validating_pilots")
            if not predecessors_complete(read_json(binding["pilot"] / "plan.json")):
                raise ValueError("The original predecessor gate no longer passes")
            receipt_path = operation / "pilots-verified.json"
            if receipt_path.is_file():
                receipt = read_json(receipt_path)
                _verify_saved_pilots(receipt)
            else:
                receipt = verify_pilots(binding)
                write_new(receipt_path, receipt)

            _wait_resources(plan, phase)
            phase("benchmark_admission")
            reuse = {name: Path(path) for name, path in receipt["reuse"].items()}
            run_admission(binding["study"], reuse=reuse)
            require_admission(binding["study"])
            prepare_queue_controller(binding["study"], Path(plan["controller_root"]))
            phase("admission_verified")
            _verify_saved_pilots(receipt)
            validate_handoff(plan)
            _wait_resources(plan, phase)
            _run_benchmark(plan, operation, phase)
            status["state"] = "complete"
            phase("benchmark_saved_and_verified")
            return status
        except BaseException as error:
            status.update(state="failed", error=str(error))
            phase("stopped_for_review")
            raise
