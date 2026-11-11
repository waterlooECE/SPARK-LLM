"""Continue the existing Nebula sequence after a reviewed analysis handoff."""

from datetime import datetime, timezone
import fcntl
import os
from pathlib import Path
import subprocess

from ..artifacts import file_sha256, read_json, write_new
from ..execution.queued_job import publish
from .bundles import verify_bundle
from .catalog import (
    load_catalog,
    load_personal_settings,
    resolve_study,
    study_settings,
)
from .preparation import load_instances
from .queue_controller import require_queue_controller
from .runner import load_campaign
from .study_session import _verified_checkpoints, session_active, session_status
from .workflow_completion import require_completed_workflow


def validate_binding(plan: dict, item: dict) -> None:
    """Require the selected campaign and its server paths without changing inputs."""
    campaign = Path(plan["remote_root"]) / item["id"] / "input-shape"
    frozen = load_campaign(campaign)
    requirements = campaign.parent / "checks/input-shape-required-pairs.json"
    if (
        file_sha256(campaign / "plan.json") != item["plan_sha256"]
        or file_sha256(requirements) != item["requirements_sha256"]
        or len(frozen["order"]) != 33
        or len(read_json(requirements)["comparisons"]) != 45
    ):
        raise ValueError("Campaign differs from the authorized 33-run selection")

    for condition in frozen["conditions"]:
        config = read_json(campaign / condition["config"])
        if (
            condition["document_count"] != 500
            or config["generation"]["max_new_tokens"] != 1024
            or config["merge"]["max_source_tokens"] != 31687
        ):
            raise ValueError("Campaign differs from the selected budget or workload")

    tools = Path(plan["tools"])
    profiles = load_instances(tools, load_catalog(tools))
    profile = profiles[item["id"]]
    settings = study_settings(profile, load_personal_settings(tools, tools / ".env"))
    resolved = resolve_study(tools, profile, settings)
    if (
        resolved.remote_study != str(campaign.parent)
        or resolved.local_study != Path(plan["checkpoint_root"]) / item["id"]
        or settings.get("RESULTS_REMOTE")
        or settings.get("RESULTS_CLEANUP")
        or settings.get("RESULTS_UPLOAD_MODE") not in (None, "", "sync")
    ):
        raise ValueError("Nebula destinations or backup settings changed")


def verify_completed_study(plan: dict, operation: Path, item: dict) -> None:
    """Check the finished workflow, all archive receipts and full-audit evidence."""
    checkpoint = Path(plan["checkpoint_root"]) / item["id"]
    outcome = session_status(checkpoint)
    require_completed_workflow(
        checkpoint,
        outcome,
        campaign="input-shape",
        campaign_id=item["campaign_id"],
        requirements_sha256=item["requirements_sha256"],
        required_pairs=item["required_output_pairs"],
    )

    verified = _verified_checkpoints(checkpoint, ("input-shape",), complete=True)
    counts = verified["input-shape"]
    if (
        counts["campaign_id"] != item["campaign_id"]
        or counts["successful_runs"] != 33
        or counts["checkpoint_receipts"] != 33
    ):
        raise ValueError("Benchmark lacks 33 successful checksum-bound checkpoints")

    summary = checkpoint / "input-shape/reports/summary.json"
    audits = sorted((checkpoint / "control").glob("input-shape-*-audit-*.json"))
    if not audits:
        raise ValueError("Benchmark lacks its full campaign audit")

    audit = read_json(audits[-1])
    if (
        audit["campaign_id"] != item["campaign_id"]
        or audit["plan_sha256"] != item["plan_sha256"]
        or audit["full_validation"] is not True
        or audit["local_and_server_reports_identical"] is not True
        or audit["summary_sha256"] != file_sha256(summary)
    ):
        raise ValueError("Full campaign audit does not match the selected results")

    write_new(
        operation / (item["id"] + "-complete.json"),
        dict(
            campaign_id=item["campaign_id"],
            checkpoints=verified,
            audit_sha256=file_sha256(audits[-1]),
            analysis_output=outcome.get("analysis_output"),
            quality=outcome.get("quality"),
        ),
    )


def verify_readiness(plan: dict) -> dict:
    """Check both completed admission decisions without rerunning their pilots."""
    readiness = Path(plan["readiness_operation"])
    if (
        file_sha256(readiness / "plan.json") != plan["readiness_plan_sha256"]
        or file_sha256(readiness / "run_readiness.py")
        != plan["readiness_controller_sha256"]
    ):
        raise ValueError("The selected readiness operation changed")

    status = read_json(readiness / "status.json")
    expected = [item["id"] for item in plan["studies"]]
    if (
        status.get("state") != "complete"
        or status.get("ready") is not True
        or status.get("completed") != expected
    ):
        raise ValueError("Both selected models must finish readiness")

    archives = {}
    for item in plan["studies"]:
        study = Path(plan["remote_root"]) / item["id"]
        require_queue_controller(study)
        archive = readiness / "bundles" / (item["id"] + "-admission.tar.gz")
        verify_bundle(archive, directory=study / "admission")
        archives[item["id"]] = file_sha256(archive)

    return dict(archives=archives)


def run_recovery(plan_path: Path, *, check_only: bool = False) -> None:
    """Preserve the completed small cohort and launch the pending 7B workflow once."""
    plan_path = plan_path.resolve()
    operation = plan_path.parent
    plan = read_json(plan_path)
    previous = Path(plan["previous_operation"])
    if file_sha256(previous / "plan.json") != plan["previous_plan_sha256"]:
        raise ValueError("Previous sequence binding changed")

    original = read_json(previous / "plan.json")
    for name in (
        "studies",
        "remote_root",
        "checkpoint_root",
        "tools",
        "driver_python",
        "readiness_operation",
        "readiness_plan_sha256",
        "readiness_controller_sha256",
    ):
        if plan[name] != original[name]:
            raise ValueError(f"Recovery changed the retained sequence field: {name}")

    if (
        len(plan["studies"]) != 2
        or plan["cloud_backups"] is not False
        or plan["total_benchmark_runs"] != 66
    ):
        raise ValueError("Recovery differs from the authorized two-model sequence")

    for item in plan["studies"]:
        validate_binding(plan, item)

    readiness = verify_readiness(plan)
    small, large = plan["studies"]
    if check_only:
        checkpoint = Path(plan["checkpoint_root"]) / small["id"]
        require_completed_workflow(
            checkpoint,
            session_status(checkpoint),
            campaign="input-shape",
            campaign_id=small["campaign_id"],
            requirements_sha256=small["requirements_sha256"],
            required_pairs=small["required_output_pairs"],
        )
        return

    completed = []
    status = dict(
        state="starting",
        completed=completed,
        cloud_backups=False,
        total_benchmark_runs=66,
    )

    def record(state, **fields):
        status.update(
            state=state, updated_utc=datetime.now(timezone.utc).isoformat(), **fields
        )
        publish(operation / "status.json", status)

    with (operation / "operation.lock").open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            write_new(operation / "readiness-verified.json", readiness)
            verify_completed_study(plan, operation, small)
            completed.append(small["id"])
            study = Path(plan["remote_root"]) / large["id"]
            checkpoint = Path(plan["checkpoint_root"]) / large["id"]
            if session_active(checkpoint):
                raise ValueError("The 7B workflow is already active")

            for submission in study.rglob("queue/submission.json"):
                finish = submission.parent / "finish.json"
                if not finish.is_file():
                    raise ValueError("Accepted 7B queue work has no terminal receipt")
                outcome = read_json(finish)
                if outcome["exit_code"] != 0 or not outcome["cleanup_complete"]:
                    raise ValueError("Existing 7B queue outcome requires review")

            record("running", current_study=large["id"], phase="benchmark_workflow")
            tools = Path(plan["tools"])
            command = [
                plan["driver_python"],
                str(tools / "scripts/study.py"),
                "resume",
                large["id"],
                "--on-server",
                "--analyze",
                "--foreground",
            ]
            with (operation / (large["id"] + ".log")).open("xb") as stream:
                result = subprocess.run(
                    command,
                    cwd=tools,
                    env=dict(
                        os.environ,
                        PYTHONUNBUFFERED="1",
                        PYTHONPATH=str(tools / "src"),
                        PYTHONDONTWRITEBYTECODE="1",
                    ),
                    stdin=subprocess.DEVNULL,
                    stdout=stream,
                    stderr=subprocess.STDOUT,
                    check=False,
                )
            if result.returncode not in (0, 3):
                raise RuntimeError(
                    f"7B workflow exited with {result.returncode}; review before retry"
                )

            verify_completed_study(plan, operation, large)
            completed.append(large["id"])
            record("complete", phase="both_models_saved_and_verified")
        except BaseException as error:
            record("failed", error=str(error))
            raise
