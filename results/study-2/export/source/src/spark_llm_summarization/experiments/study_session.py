"""Keep a detached controller and its final local processing in one session."""

from datetime import datetime, timezone
import fcntl
import json
import math
import os
from pathlib import Path, PurePosixPath
import shutil
import subprocess
import sys

from spark_llm_summarization.artifacts import (
    file_sha256,
    json_bytes,
    read_json,
    save_source_snapshot,
)
from spark_llm_summarization.experiments.archive_cache import archived_file
from spark_llm_summarization.experiments import workflows
from spark_llm_summarization.experiments.study import frozen_report
from spark_llm_summarization.experiments.study_remote import read_deferrals
from spark_llm_summarization.experiments.session_supervisor import diagnostic_directory


CAFFEINATE = Path("/usr/bin/caffeinate")
STOPPED_STATES = {"study_complete", "study_incomplete", "time_budget_reached"}
SESSION_SCRIPTS = (
    "run_study_session.py",
    "run_study.py",
    "run_experiments.py",
    "export_results.py",
    "validate_summaries.py",
)


def _publish(path: Path, record: dict) -> None:
    temporary = path.with_name("." + path.name + ".tmp")
    temporary.write_bytes(json_bytes(record))
    temporary.replace(path)


def _lock_held(lock):
    if not lock.is_file():
        return False

    with lock.open("r") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True

        fcntl.flock(stream, fcntl.LOCK_UN)

    return False


def session_active(study: str | Path) -> bool:
    """Check the lock held through execution, collection and analysis."""
    return _lock_held(Path(study) / "control/workflow.lock")


def session_status(study: str | Path) -> dict | None:
    """Return the latest session outcome separately from controller progress."""
    study = Path(study).resolve()
    pointer = study / "control/workflow-current.json"
    if not pointer.is_file():
        return None

    launch = read_json(pointer)
    batch = Path(launch["session"])
    if not batch.resolve().is_relative_to(study / "control"):
        raise ValueError("Session status must stay under the study control directory")

    active = session_active(study)
    try:
        status = read_json(batch / "status.json")
    except (OSError, ValueError):
        status = dict(state="unknown", phase="unreadable_status")

    diagnostic = launch.get("diagnostics")
    if diagnostic:
        path = Path(diagnostic) / "supervisor.json"
        if path.is_file():
            status["supervisor"] = read_json(path)

    if not active and status.get("state") in {"running", "starting", "unknown"}:
        status.update(
            state="failed",
            error="Workflow is inactive without a terminal outcome; inspect its diagnostic log",
        )

    status.update(pid=launch["pid"], log=launch["log"], active=active)
    return status


def _capture(root, batch, requirements, deferrals):
    save_source_snapshot(batch)
    source = batch / "source"
    hashes = read_json(batch / "source-hashes.json")

    def retain(name, original):
        destination = source / name
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(original, destination)
        hashes[name] = file_sha256(destination)

    names = ["configs/studies.toml", "pyproject.toml", "uv.lock", ".python-version"]
    names.extend("scripts/" + name for name in SESSION_SCRIPTS)
    for name in names:
        retain(name, root / name)

    copied = {}
    for campaign, path in requirements.items():
        name = f"inputs/requirements/{campaign}.json"
        retain(name, path)
        copied[campaign] = name

    copied_deferrals = None
    if deferrals is not None:
        review = read_deferrals(deferrals)
        copied_deferrals = "inputs/deferrals/review.json"
        retain(copied_deferrals, deferrals)
        for item in review["evidence"]:
            retain("inputs/deferrals/" + item["path"], deferrals.parent / item["path"])

    (batch / "source-hashes.json").write_bytes(json_bytes(hashes))
    return copied, copied_deferrals


def _connection_settings(root, settings):
    python = settings.get("STUDY_PYTHON") or settings["REMOTE_PYTHON"]
    if not PurePosixPath(python).is_absolute():
        raise ValueError("The driver Python must be an absolute server path")

    identity = settings.get("SSH_KEY", "")
    if identity:
        identity_path = Path(identity).expanduser()
        if not identity_path.is_absolute():
            identity_path = root / identity_path

        identity = str(identity_path)

    return {
        "server": settings["SERVER"],
        "python": python,
        "identity_file": identity,
    }


def launch_session(
    root,
    resolved,
    settings,
    *,
    requirements=None,
    max_hours=None,
    retry_runs=(),
    analyze=False,
    on_server=False,
    python=sys.executable,
) -> int:
    """Launch a captured detached workflow without copying personal shell content.

    Runtime records retain resolved account names and file paths, including the
    SSH identity path. They never copy a private key or unrelated env values.
    """
    root = Path(root).resolve()
    study = resolved.local_study.resolve()
    requirements = requirements or {}
    if set(requirements) - set(resolved.profile.campaigns):
        raise ValueError("Quality declarations must name selected campaigns")

    connection = _connection_settings(root, settings)
    cleanup = settings.get("RESULTS_CLEANUP", "")
    if cleanup not in {"", "archives", "raw"}:
        raise ValueError("RESULTS_CLEANUP must be empty, archives or raw")

    if cleanup and not settings.get("RESULTS_REMOTE"):
        raise ValueError("RESULTS_CLEANUP requires RESULTS_REMOTE")

    if cleanup == "raw" and not on_server:
        raise ValueError("Raw cleanup requires server-hosted control")

    upload_mode = settings.get("RESULTS_UPLOAD_MODE") or "sync"
    if upload_mode not in {"sync", "deferred", "background"}:
        raise ValueError("RESULTS_UPLOAD_MODE must be sync, deferred or background")
    if upload_mode in {"background", "deferred"} and (
        not on_server or not settings.get("RESULTS_REMOTE")
    ):
        raise ValueError(
            "Queued uploads require server-hosted control and RESULTS_REMOTE"
        )

    if upload_mode == "deferred" and cleanup == "raw":
        raise ValueError("Deferred uploads require retaining local raw results")

    reserve_gib = float(settings.get("RESULTS_UPLOAD_RESERVE_GIB") or 2)
    pending_gib = float(settings.get("RESULTS_UPLOAD_MAX_PENDING_GIB") or 1)
    restore_gib = float(settings.get("RESULTS_RAW_RESTORE_MAX_GIB") or 4)
    account_root = settings.get("RESULTS_ACCOUNT_ROOT") or None
    account_budget = settings.get("RESULTS_ACCOUNT_BUDGET_GIB") or None
    if (account_root is None) != (account_budget is None):
        raise ValueError("Account storage needs both a root and a positive budget")

    if account_budget is not None:
        account_budget = float(account_budget)
        if not math.isfinite(account_budget) or account_budget <= 0:
            raise ValueError("Account storage budget must be positive finite GiB")

    if any(
        not math.isfinite(value) or value <= 0
        for value in (reserve_gib, pending_gib, restore_gib)
    ):
        raise ValueError("Upload disk budgets must be positive finite GiB values")

    rclone_config = settings.get("RCLONE_CONFIG", "")
    if rclone_config:
        rclone_config = str((root / Path(rclone_config).expanduser()).resolve())

    control = study / "control"
    control.mkdir(parents=True, exist_ok=True)
    if _lock_held(control / "controller.lock"):
        raise RuntimeError("A study controller is already active")

    with (control / "workflow.lock").open("a+") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise RuntimeError("A study workflow is already active") from error

        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        batch = control / f"workflow-{stamp}-{os.getpid()}"
        batch.mkdir()
        copied, deferrals = _capture(root, batch, requirements, resolved.deferrals)
        request = dict(
            format_version=1,
            study=resolved.profile.id,
            local_study=str(study),
            remote_study=resolved.remote_study,
            campaigns=list(resolved.profile.campaigns),
            max_hours=max_hours,
            retry_runs=list(retry_runs),
            analyze=analyze,
            on_server=on_server,
            execution_backend=resolved.profile.execution_backend,
            backup_remote=settings.get("RESULTS_REMOTE", ""),
            cleanup_archives=cleanup == "archives",
            cleanup_raw=cleanup == "raw",
            raw_restore_max_gib=restore_gib,
            upload_mode=upload_mode,
            upload_reserve_gib=reserve_gib,
            upload_max_pending_gib=pending_gib,
            account_storage_root=account_root,
            account_storage_budget_gib=account_budget,
            rclone_config=rclone_config,
            experiment_number=resolved.profile.experiment_number,
            requirements=copied,
            deferrals=deferrals,
            python=python,
            connection=connection,
        )
        request_path = batch / "request.json"
        request_path.write_bytes(json_bytes(request))
        _publish(batch / "status.json", dict(state="starting", phase="launching"))
        command = [
            python,
            "-m",
            "spark_llm_summarization.experiments.session_supervisor",
            str(request_path),
            "--lock-fd",
            str(lock.fileno()),
        ]
        if CAFFEINATE.is_file():
            command = [str(CAFFEINATE), "-i", *command]

        diagnostics = diagnostic_directory(batch)
        log = diagnostics / "workflow.log"
        environment = dict(
            os.environ,
            PYTHONPATH=str(batch / "source/src"),
            PYTHONDONTWRITEBYTECODE="1",
            PYTHONUNBUFFERED="1",
        )
        try:
            with log.open("xb") as stream:
                process = subprocess.Popen(
                    command,
                    cwd=root,
                    env=environment,
                    stdin=subprocess.DEVNULL,
                    stdout=stream,
                    stderr=subprocess.STDOUT,
                    pass_fds=(lock.fileno(),),
                    start_new_session=True,
                )
        except BaseException as error:
            _publish(batch / "status.json", dict(state="failed", error=str(error)))
            raise

        launched = dict(
            pid=process.pid, session=str(batch), log=str(log), diagnostics=str(diagnostics)
        )
        _publish(control / "workflow-current.json", launched)

    print(json.dumps(launched, indent=2), flush=True)
    return 0


def _validate_capture(batch, request):
    source = batch / "source"
    if request.get("format_version") != 1:
        raise ValueError("Unsupported study workflow request")

    for name, checksum in read_json(batch / "source-hashes.json").items():
        if file_sha256(source / name) != checksum:
            raise ValueError(f"Captured workflow source changed: {name}")


def _controller_command(source, request):
    connection = request["connection"]
    command = [
        request["python"],
        str(source / "scripts/run_study.py"),
        "--local-study",
        request["local_study"],
        "--remote-study",
        request["remote_study"],
        "--server",
        connection["server"],
        "--remote-python",
        connection["python"],
        "--campaigns",
        *request["campaigns"],
    ]
    if connection["identity_file"]:
        command.extend(["--ssh-key", connection["identity_file"]])

    if request.get("on_server"):
        command.append("--on-server")

    if request.get("account_storage_root"):
        command.extend([
            "--account-storage-root", request["account_storage_root"],
            "--account-storage-budget-gib", str(request["account_storage_budget_gib"]),
        ])

    if request.get("execution_backend", "spark_standalone") != "spark_standalone":
        command.extend(["--execution-backend", request["execution_backend"]])

    if request.get("backup_remote"):
        command.extend(["--backup-remote", request["backup_remote"]])

    if request.get("cleanup_archives"):
        command.append("--cleanup-archives")

    if request.get("cleanup_raw"):
        command.append("--cleanup-raw")

    if request.get("cleanup_raw") or request.get("cleanup_archives"):
        command.extend(
            [
                "--raw-restore-max-gib",
                str(request["raw_restore_max_gib"]),
            ]
        )
        if request.get("upload_mode") not in {"background", "deferred"}:
            command.extend(["--upload-reserve-gib", str(request["upload_reserve_gib"])])

    if request.get("upload_mode") in {"background", "deferred"}:
        command.extend(
            [
                "--upload-mode",
                request["upload_mode"],
                "--upload-reserve-gib",
                str(request["upload_reserve_gib"]),
            ]
        )
        if request["upload_mode"] == "background":
            command.extend(
                [
                    "--upload-max-pending-gib",
                    str(request["upload_max_pending_gib"]),
                ]
            )

    if request.get("rclone_config"):
        command.extend(["--rclone-config", request["rclone_config"]])

    if request.get("experiment_number") is not None:
        command.extend(["--experiment-number", str(request["experiment_number"])])

    if request["max_hours"] is not None:
        command.extend(["--max-hours", str(request["max_hours"])])

    for identifier in request["retry_runs"]:
        command.extend(["--retry-run", identifier])

    if request["deferrals"]:
        command.extend(["--deferrals", str(source / request["deferrals"])])

    return command


def _checkpoint_archives(study, campaign, plan, run, checked):
    prefix = f"{campaign}-{run['order_index'] + 1:03d}-{run['run_id']}"
    number = run["attempt_count"]
    if number > 1:
        prefix += f"-attempt-{number:04d}"

    proof_path = study / "control" / (prefix + "-verified.json")
    if not proof_path.is_file():
        return False

    proof = read_json(proof_path)
    remote = read_json(study / "control" / (prefix + "-remote.json"))
    if (
        proof.get("campaign") != campaign
        or proof.get("run_id") != run["run_id"]
        or proof.get("attempt_number") != number
        or proof.get("order_index") != run["order_index"]
        or proof.get("state") != "success"
        or not proof.get("success")
        or not proof.get("bundle_verified")
        or not proof.get("summary_byte_identical")
        or remote.get("campaign_id") != plan["campaign_id"]
        or remote.get("run_id") != run["run_id"]
        or remote.get("attempt_number", 1) != number
        or remote.get("state") != "success"
        or proof.get("summary_sha256") != remote.get("summary_sha256")
    ):
        raise ValueError(f"Local checkpoint proof differs: {run['run_id']}")

    attempt_kind = "attempt" if number == 1 else "attempts"
    for field, kind in (
        ("attempt_archive", attempt_kind),
        ("report_archive", "reports"),
    ):
        archive = (study / proof[field]).resolve()
        if not archive.is_relative_to(study):
            raise ValueError("Checkpoint archive must stay under the local study")

        checksum = remote["bundles"][kind]["sha256"]
        if not archive.exists():
            uploaded = archived_file(
                study, archive, sha256=checksum, campaign_id=plan["campaign_id"],
                run_id=run["run_id"], attempt_number=number,
            )
            if uploaded is None:
                raise ValueError("Missing checkpoint archive has no cleanup record")
            companion = Path(str(archive) + ".sha256")
            if companion.is_symlink() or companion.read_text().strip() != checksum:
                raise ValueError("Retained archive checksum differs from its run")
            checked[archive] = checksum
            continue

        if archive in checked:
            if checked[archive] != checksum:
                raise ValueError("Checkpoint receipts disagree about an archive")
        elif file_sha256(archive) != checksum:
            raise ValueError(f"Local checkpoint archive changed: {archive}")
        else:
            checked[archive] = checksum

    return True


def _verified_checkpoints(study, campaigns, *, complete):
    study = Path(study).resolve()
    checked = {}
    outcomes = {}
    for campaign in campaigns:
        directory = study / campaign
        plan = read_json(directory / "plan.json")
        saved = directory / "reports/summary.json"
        report = read_json(saved) if saved.is_file() else None
        revalidated = report is None
        if report is None:
            report = frozen_report(study, campaign)["report"]

        if report.get("campaign_id") != plan["campaign_id"]:
            raise ValueError("Local checkpoint report belongs to another campaign")

        expected = {row["run_id"] for row in plan["order"]}
        observed = [row["run_id"] for row in report["runs"]]
        if len(set(observed)) != len(observed) or set(observed) != expected:
            raise ValueError("Local checkpoint report does not cover the frozen order")

        if complete and any(row["state"] != "success" for row in report["runs"]):
            raise ValueError(
                "The completed controller has an incomplete campaign report"
            )

        succeeded = [row for row in report["runs"] if row["state"] == "success"]
        proofs = sum(
            _checkpoint_archives(study, campaign, plan, run, checked)
            for run in succeeded
        )
        if proofs != len(succeeded) and not revalidated:
            rebuilt = frozen_report(study, campaign)["report"]
            if json_bytes(rebuilt) != json_bytes(report):
                raise ValueError("Restored campaign differs from its saved report")

            revalidated = True

        outcomes[campaign] = dict(
            campaign_id=plan["campaign_id"],
            successful_runs=len(succeeded),
            checkpoint_receipts=proofs,
            restored_campaign_revalidated=revalidated,
        )

    return outcomes


def _postprocess(batch, study, request, outcome):
    with (study / "control/controller.lock").open("a+") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise RuntimeError(
                "A controller started before final local processing"
            ) from error

        stopped = read_json(study / "status.json")["state"]
        if stopped not in STOPPED_STATES:
            raise ValueError("The study is no longer stopped")

        outcome["phase"] = "verifying_checkpoints"
        _publish(batch / "status.json", outcome)
        outcome["checkpoints"] = _verified_checkpoints(
            study, request["campaigns"], complete=stopped == "study_complete"
        )
        outcome["collection"] = "verified_controller_checkpoints"
        if not request["analyze"]:
            return 0

        outcome["phase"] = "analysis"
        _publish(batch / "status.json", outcome)
        source = batch / "source"
        output = study / "analysis" / batch.name
        campaigns = {name: study / name for name in request["campaigns"]}
        requirements = {
            name: source / relative
            for name, relative in request["requirements"].items()
        }
        exit_code = workflows.analyze(
            source, campaigns, output, requirements, python=request["python"]
        )
        analysis = read_json(output / "workflow.json")
        outcome.update(
            analysis_output=str(output),
            analysis_exit_code=exit_code,
            quality=analysis["quality"],
        )
        return exit_code


def run_session(request_path: str | Path) -> int:
    """Run one controller and final processing with their captured implementation."""
    request_path = Path(request_path).resolve()
    batch = request_path.parent
    source = batch / "source"
    outcome = dict(state="running", phase="validating_capture")
    _publish(batch / "status.json", outcome)
    try:
        request = read_json(request_path)
        _validate_capture(batch, request)
        study = Path(request["local_study"])
        environment = dict(
            os.environ,
            PYTHONPATH=str(source / "src"),
            PYTHONDONTWRITEBYTECODE="1",
        )
        command = _controller_command(source, request)
        outcome.update(phase="controller", controller="running")
        _publish(batch / "status.json", outcome)
        subprocess.run(command, cwd=source, env=environment, check=True)
        stopped = read_json(study / "status.json")["state"]
        if stopped not in STOPPED_STATES:
            raise ValueError(f"Controller did not publish a stopped outcome: {stopped}")

        outcome["controller"] = stopped
        exit_code = _postprocess(batch, study, request, outcome)

        outcome.update(state="complete", phase="finished", exit_code=exit_code)
    except (
        OSError,
        ValueError,
        RuntimeError,
        KeyError,
        subprocess.CalledProcessError,
    ) as error:
        exit_code = (
            error.returncode if isinstance(error, subprocess.CalledProcessError) else 1
        )
        if outcome["phase"] == "controller":
            outcome["controller"] = "failed"
        elif outcome["phase"] == "verifying_checkpoints":
            outcome["collection"] = "failed"

        outcome.update(state="failed", error=str(error), exit_code=exit_code)
        print(f"Study workflow failed: {error}", file=sys.stderr, flush=True)

    _publish(batch / "status.json", outcome)
    return exit_code
