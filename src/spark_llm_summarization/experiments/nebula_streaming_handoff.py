"""Start the frozen streaming benchmark after the selected 14B workflow clears."""

from datetime import datetime, timezone
import fcntl
import os
from pathlib import Path
import subprocess
import sys
import time

from ..artifacts import file_sha256, read_json, write_new
from ..execution.queued_job import publish
from .bundles import extract_bundle, verify_bundle
from .nebula import WORKSPACE
from .nebula_admission import admission_inputs
from .nebula_benchmark_recovery import verify_completed_study
from .preparation import register_instance
from .study_session import _lock_held, _verified_checkpoints, session_status
from .workflow_completion import require_completed_workflow


def _bound(path, digest):
    if file_sha256(path) != digest:
        raise ValueError(f"Frozen handoff input changed: {path}")


def _wait_for_predecessor(root, predecessor, operation, record, poll_seconds):
    checkpoint = root / "checkpoints" / predecessor["id"]
    campaign = root / "runs" / predecessor["id"] / "input-shape"
    _bound(campaign / "plan.json", predecessor["plan_sha256"])
    last = campaign / "attempts" / predecessor["final_run_id"]
    while True:
        outcome = session_status(checkpoint)
        if outcome is None:
            raise ValueError("The selected 14B workflow has no status pointer")

        if not outcome["active"]:
            break

        record("waiting_for_14b", predecessor_phase=outcome["phase"])
        time.sleep(poll_seconds)

    verify_completed_study(
        dict(checkpoint_root=str(checkpoint.parent)), operation, predecessor
    )
    attempts = sorted(last.glob("attempt-*"))
    if not attempts:
        raise ValueError("The last 14B run has no saved attempt")

    accepted = attempts[-1]
    request = read_json(accepted / "queue/request.json")
    finish = read_json(accepted / "queue/finish.json")
    if (
        finish["token"] != request["token"]
        or finish["exit_code"] != 0
        or finish["cleanup_complete"] is not True
        or read_json(accepted / "result/accepted.json")["success"] is not True
    ):
        raise ValueError("The last 14B allocation has no accepted cleanup receipt")


def _workspace_idle(root):
    for directory in ("runs", "checkpoints"):
        if any(
            _lock_held(path) for path in (root / directory).glob("*/control/*.lock")
        ):
            return False

    for request in (root / "runs").glob("*/**/queue/request.json"):
        finish = request.parent / "finish.json"
        if not finish.is_file() or not read_json(finish).get("cleanup_complete"):
            raise ValueError(
                f"Workspace contains unresolved queue work: {request.parent}"
            )

    return True


def _install(root, tools, archive, study_id, identity):
    study = root / "runs" / study_id
    extract_bundle(archive, study)
    plan, observed = admission_inputs(study)
    if observed != identity or len(plan["order"]) != 3:
        raise ValueError("Installed study differs from the authorized three timings")

    register_instance(
        tools,
        "nebula-document-streaming",
        study_id,
        {"input-shape": "checks/input-shape-required-pairs.json"},
    )
    with (tools / ".env").open("x") as stream:
        stream.write(f'LOCAL_STUDIES_ROOT="{root / "checkpoints"}"\n')

    return study


def run_streaming_handoff(plan_path: Path) -> None:
    """Wait without an allocation, then run the standard admission and study workflow."""
    operation = plan_path.resolve().parent
    _bound(plan_path, (operation / "plan.sha256").read_text().strip())
    plan = read_json(plan_path)
    root = Path(WORKSPACE)
    tools = operation / "tools"
    archive = operation / "study.tar.gz"
    study_id = plan["study_id"]
    identity = plan["study_identity"]
    checkpoint = root / "checkpoints" / study_id
    poll_seconds = plan["poll_seconds"]

    _bound(archive, plan["archive_sha256"])
    verify_bundle(archive)
    for name, checksum in plan["tool_files_sha256"].items():
        path = (tools / name).resolve()
        if not path.is_relative_to(tools.resolve()):
            raise ValueError("Handoff tool path is outside its deployment")

        _bound(path, checksum)

    def record(phase, *, state="running", **fields):
        publish(
            operation / "status.json",
            dict(
                state=state,
                phase=phase,
                study=study_id,
                planned_runs=3,
                updated_utc=datetime.now(timezone.utc).isoformat(),
                **fields,
            ),
        )

    with (operation / "operation.lock").open("x") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            _wait_for_predecessor(
                root, plan["predecessor"], operation, record, poll_seconds
            )
            while not _workspace_idle(root):
                record("waiting_for_workspace")
                time.sleep(poll_seconds)

            record("installing_new_study")
            study = _install(root, tools, archive, study_id, identity)
            source = study / "input-shape/source"
            environment = dict(
                os.environ, PYTHONUNBUFFERED="1", PYTHONDONTWRITEBYTECODE="1"
            )
            record("admission")
            with (operation / "admission.log").open("xb") as log:
                subprocess.run(
                    [
                        plan["worker_python"],
                        str(source / "scripts/admit_nebula.py"),
                        "--study",
                        str(study),
                    ],
                    env=dict(environment, PYTHONPATH=str(source / "src")),
                    stdin=subprocess.DEVNULL,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    cwd=source,
                    check=True,
                )

            while not _workspace_idle(root):
                record("waiting_to_start_benchmarks")
                time.sleep(poll_seconds)

            record("streaming_benchmark")
            write_new(operation / "benchmark-launch-intent.json", identity)
            with (operation / "benchmark.log").open("xb") as log:
                result = subprocess.run(
                    [
                        sys.executable,
                        str(tools / "scripts/study.py"),
                        "resume",
                        study_id,
                        "--on-server",
                        "--analyze",
                        "--foreground",
                    ],
                    env=dict(environment, PYTHONPATH=str(tools / "src")),
                    stdin=subprocess.DEVNULL,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    cwd=tools,
                    check=False,
                )

            outcome = require_completed_workflow(
                checkpoint,
                session_status(checkpoint),
                campaign="input-shape",
                campaign_id=identity["campaign_id"],
                requirements_sha256=identity["requirements_sha256"],
                required_pairs=3,
            )
            if result.returncode != outcome["exit_code"]:
                raise ValueError(
                    "Streaming workflow returned an inconsistent exit code"
                )

            checked = _verified_checkpoints(checkpoint, ("input-shape",), complete=True)
            if checked["input-shape"]["checkpoint_receipts"] != 3:
                raise ValueError("Streaming benchmark lacks three verified checkpoints")

            record("streaming_results_verified", state="complete", checkpoints=checked)
        except BaseException as error:
            record("stopped_for_review", state="failed", error=str(error))
            raise
