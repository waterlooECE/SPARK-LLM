"""Run frozen study stages sequentially, checkpointing each outcome locally."""

import fcntl
import json
import math
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

from spark_llm_summarization.artifacts import (
    file_sha256,
    json_bytes,
    read_json,
    save_source_snapshot,
    write_new,
)
from spark_llm_summarization.experiments.bundles import (
    create_bundle,
    extract_bundle,
    result_file_signatures,
    verify_bundle,
)
from spark_llm_summarization.experiments.runner import attempts_for, load_campaign
from spark_llm_summarization.experiments.study_remote import (
    deferred_runs,
    read_deferrals,
)

HELPER = Path(__file__).with_name("study_remote.py")


def seed_local_campaigns(study: str | Path, snapshot: str | Path) -> list[str]:
    """Seed missing working campaigns from an already verified study snapshot.

    Existing matching campaigns keep their local attempts and receipts. A new
    copy is published only after its complete payload matches the snapshot.
    """
    study, snapshot = Path(study).resolve(), Path(snapshot).resolve()
    seeded = []

    for source in sorted(snapshot.iterdir()):
        if source.is_symlink():
            raise ValueError("Study snapshots cannot contain symbolic links")

        if not source.is_dir() or not (source / "plan.json").is_file():
            continue

        if not re.fullmatch(r"[a-zA-Z0-9_-]+", source.name):
            raise ValueError(f"Invalid collected campaign name: {source.name}")

        plan = load_campaign(source)
        destination = study / source.name
        if destination.is_symlink():
            raise ValueError(f"Refusing symbolic-link campaign path: {destination}")

        if destination.exists():
            if not destination.is_dir():
                raise ValueError(f"Local campaign path is not a directory: {destination}")

            if load_campaign(destination)["campaign_id"] != plan["campaign_id"]:
                raise ValueError(f"Local campaign identity differs: {source.name}")

            continue

        signatures = result_file_signatures(source)
        expected = {name: file_sha256(source / name) for name in signatures}

        with tempfile.TemporaryDirectory(prefix=".campaign-seed-", dir=study) as temporary:
            staged = Path(temporary) / "campaign"
            shutil.copytree(
                source,
                staged,
                ignore=shutil.ignore_patterns("__pycache__", "*.pyc", ".runner.lock"),
            )
            copied = result_file_signatures(staged)
            if set(copied) != set(expected) or any(
                file_sha256(staged / name) != checksum
                for name, checksum in expected.items()
            ):
                raise ValueError(f"Copied campaign differs from snapshot: {source.name}")

            if result_file_signatures(source) != signatures:
                raise ValueError(f"Campaign snapshot changed while copying: {source.name}")

            load_campaign(staged)
            if destination.exists() or destination.is_symlink():
                raise ValueError(f"Local campaign appeared while copying: {source.name}")

            staged.rename(destination)
            seeded.append(source.name)

    return seeded


class StudySSH:
    """Send checkpoint operations and copy archives using the existing SSH identity."""

    def __init__(self, server, remote_study, python, key=None):
        self.server = server
        self.study = str(remote_study)
        self.python = str(python)
        self.source = HELPER.read_text()
        self.options = [
            "-o",
            "BatchMode=yes",
            "-o",
            "ConnectTimeout=10",
            "-o",
            "ServerAliveInterval=30",
            "-o",
            "ServerAliveCountMax=3",
        ]
        if key:
            self.options += ["-i", str(key), "-o", "IdentitiesOnly=yes"]
        else:
            self.options += ["-o", "IdentitiesOnly=no"]

    def request(self, operation, campaign, *, server=None, python=None, **fields):
        options = dict(
            operation=operation, study=self.study, campaign=campaign, **fields
        )
        command = shlex.join([str(python or self.python), "-"])
        program = (
            "import sys\n"
            + "sys.argv = ['study_remote', "
            + repr(json.dumps(options))
            + "]\n"
            + self.source
        )
        result = subprocess.run(
            ["ssh", *self.options, server or self.server, command],
            input=program,
            text=True,
            capture_output=True,
            timeout=None if operation == "attempt" else 3600,
        )

        if result.returncode:
            raise RuntimeError(
                f"Study operation {operation} failed: {result.stderr[-3000:]}"
            )

        return json.loads(result.stdout)

    def copy(self, source, destination):
        subprocess.run(
            ["scp", *self.options, self.server + ":" + source, str(destination)],
            check=True,
            timeout=300,
        )

    def prepare_continuation(self, study, review_path, campaign):
        """Install a separate, checksum-verified controller for a reviewed selection."""
        description = build_continuation(study, review_path)
        checksum = description["controller_sha256"]
        options = dict(
            campaign_id=description["review"]["campaign_id"],
            controller_sha256=checksum,
        )
        prepared = self.request("prepare_controller", campaign, **options)
        if not prepared["installed"]:
            destination = self.server + ":" + prepared["directory"] + "/controller.tar.gz"
            for suffix in ("", ".sha256"):
                subprocess.run(
                    [
                        "scp",
                        *self.options,
                        str(description["archive"]) + suffix,
                        destination + suffix,
                    ],
                    check=True,
                    timeout=300,
                )

            self.request("install_controller", campaign, **options)

        return description

    def require_idle(self, config):
        """Check all configured workers before any new inference submission."""
        spark = config["spark"]
        account = self.server.rpartition("@")[0]
        suffix = spark["driver_host"].partition(".")[2]

        def probe(host):
            hostname = host if "." in host else host + ("." + suffix if suffix else "")
            server = (account + "@" if account else "") + hostname
            return self.request(
                "probe",
                "principal",
                server=server,
                python=spark["worker_python"],
                driver_host=spark["driver_host"],
                master_ui=spark["master_ui"],
            )

        with ThreadPoolExecutor(max_workers=len(spark["expected_hosts"])) as pool:
            records = list(pool.map(probe, spark["expected_hosts"]))

        if any(record["gpu_applications"] for record in records):
            raise RuntimeError("A GPU is occupied before submission")

        master = next(record for record in records if "workers" in record)
        if master["active_applications"] or any(
            worker["cores_used"] for worker in master["workers"]
        ):
            raise RuntimeError("The existing Spark pool is busy")

        alive = {
            worker["host"].split(".")[0]
            for worker in master["workers"]
            if worker["state"] == "ALIVE"
        }
        expected = {host.split(".")[0] for host in spark["expected_hosts"]}
        if alive != expected:
            raise RuntimeError("The configured Spark worker pool changed")

        return records


def frozen_report(study, campaign):
    """Revalidate local evidence with that campaign's own retained package."""
    options = dict(operation="report", study=str(study), campaign=campaign)
    result = subprocess.run(
        [sys.executable, "-c", HELPER.read_text(), json.dumps(options)],
        text=True,
        capture_output=True,
        check=True,
        env=dict(os.environ, PYTHONDONTWRITEBYTECODE="1"),
    )
    return json.loads(result.stdout)


def build_continuation(study, review_path):
    """Capture orchestration and reviewed evidence outside frozen campaign inputs."""
    review_path = Path(review_path).resolve()
    review = read_deferrals(review_path)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    directory = Path(study) / "control" / f"continuation-{stamp}-{os.getpid()}"
    payload = directory / "payload"
    payload.mkdir(parents=True)
    save_source_snapshot(payload)

    script = Path(__file__).resolve().parents[3] / "scripts/run_experiments.py"
    destination = payload / "source/scripts/run_experiments.py"
    destination.parent.mkdir(exist_ok=True)
    shutil.copyfile(script, destination)
    hashes = read_json(payload / "source-hashes.json")
    hashes["scripts/run_experiments.py"] = file_sha256(destination)
    (payload / "source-hashes.json").write_bytes(json_bytes(hashes))
    shutil.copyfile(review_path, payload / "review.json")

    for evidence in review["evidence"]:
        destination = payload / evidence["path"]
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(review_path.parent / evidence["path"], destination)

    read_deferrals(payload / "review.json")
    archive = directory / "controller.tar.gz"
    create_bundle(payload, archive)
    description = dict(
        archive=str(archive),
        controller_sha256=file_sha256(archive),
        review=review,
        review_sha256=file_sha256(payload / "review.json"),
    )
    write_new(directory / "controller.json", description)
    return description


def stage_sequence(study, campaigns=("principal", "natural")):
    """Keep each selected campaign's frozen stage order and explicit campaign order."""
    if (
        not campaigns
        or len(set(campaigns)) != len(campaigns)
        or any(not re.fullmatch(r"[a-zA-Z0-9_-]+", name) for name in campaigns)
    ):
        raise ValueError("Select unique campaign directory names")

    sequence = []
    for name in campaigns:
        plan = load_campaign(Path(study) / name)
        if plan["purpose"] not in {"benchmark", "calibration"}:
            raise ValueError(
                "The study batch requires frozen benchmark or calibration campaigns"
            )

        for stage in plan.get("stage_order", [None]):
            runs = [run for run in plan["order"] if run.get("stage") == stage]
            if not runs:
                raise ValueError("A declared study stage contains no runs")

            sequence.append(
                dict(
                    campaign=name,
                    stage=stage,
                    runs=runs,
                    campaign_id=plan["campaign_id"],
                )
            )

    return sequence


def publish_status(study, **fields):
    path = study / "status.json"
    record = read_json(path) if path.exists() else {}
    record.update(
        fields,
        controller_pid=os.getpid(),
        updated_utc=datetime.now(timezone.utc).isoformat(),
    )
    handle, temporary = tempfile.mkstemp(prefix=".status-", dir=study)
    with os.fdopen(handle, "wb") as stream:
        stream.write(json_bytes(record))

    os.replace(temporary, path)


def fetch_archive(study, transport, description):
    archive = study / "bundles" / Path(description["path"]).name
    archive.parent.mkdir(exist_ok=True)
    if not archive.exists():
        incoming = archive.with_suffix(archive.suffix + ".download")
        transport.copy(description["path"], incoming)
        if file_sha256(incoming) != description["sha256"]:
            raise ValueError("Transferred archive checksum differs")

        incoming.rename(archive)

    if file_sha256(archive) != description["sha256"]:
        raise ValueError("Existing local archive differs from the server receipt")

    checksum = Path(str(archive) + ".sha256")
    if not checksum.exists():
        checksum.write_text(description["sha256"] + "\n")

    verify_bundle(archive)
    return archive


def _restore_attempts(archive, destination, number):
    """Restore a retry's full history without replacing earlier local evidence."""
    with tempfile.TemporaryDirectory(
        prefix=".retry-copy-", dir=destination.parent
    ) as temporary:
        staged = Path(temporary) / "attempts"
        extract_bundle(archive, staged)
        expected = {f"attempt-{value:04d}" for value in range(1, number + 1)}

        if {path.name for path in staged.iterdir()} != expected:
            raise ValueError(
                "Retry archive does not contain its complete attempt history"
            )

        destination.mkdir(exist_ok=True)
        for source in staged.iterdir():
            target = destination / source.name
            if target.exists():
                original, copied = (
                    result_file_signatures(target),
                    result_file_signatures(source),
                )
                if set(original) != set(copied) or any(
                    file_sha256(target / name) != file_sha256(source / name)
                    for name in original
                ):
                    raise ValueError(
                        "Retained local attempt differs from the retry archive"
                    )
            else:
                source.rename(target)

    verify_bundle(archive, directory=destination)


def checkpoint_attempt(study, transport, campaign, run, receipt):
    """Publish a run only after archive checks and byte-identical revalidation."""
    plan = load_campaign(study / campaign)
    if (
        receipt["campaign_id"] != plan["campaign_id"]
        or receipt["run_id"] != run["run_id"]
        or receipt["index"] != run["order_index"] + 1
    ):
        raise ValueError("Checkpoint receipt does not match the frozen run")

    prefix = f"{campaign}-{run['order_index'] + 1:03d}-{run['run_id']}"
    number = receipt.get("attempt_number", 1)
    if type(number) is not int or number < 1:
        raise ValueError("Checkpoint attempt number must be a positive integer")

    if number > 1:
        prefix += f"-attempt-{number:04d}"

    remote_record = study / "control" / (prefix + "-remote.json")
    if remote_record.exists():
        if read_json(remote_record) != receipt:
            raise ValueError("Existing server receipt changed")
    else:
        write_new(remote_record, receipt)
    kind = "attempt" if number == 1 else "attempts"
    attempt_archive = fetch_archive(study, transport, receipt["bundles"][kind])
    report_archive = fetch_archive(study, transport, receipt["bundles"]["reports"])
    run_directory = study / campaign / "attempts" / run["run_id"]
    run_directory.parent.mkdir(exist_ok=True)
    attempt = run_directory / "attempt-0001"
    report_copy = study / "reports-history" / prefix
    copies = [(report_archive, report_copy)]
    if number == 1:
        copies.insert(0, (attempt_archive, attempt))
    else:
        _restore_attempts(attempt_archive, run_directory, number)

    for archive, target in copies:
        if target.exists():
            verify_bundle(archive, directory=target)
        else:
            extract_bundle(archive, target)

    summary = (report_copy / "summary.json").read_bytes()
    if file_sha256(report_copy / "summary.json") != receipt["summary_sha256"]:
        raise ValueError("Server summary differs from its archive")

    rebuilt = frozen_report(study, campaign)["report"]
    if json_bytes(rebuilt) != summary:
        raise ValueError("Local revalidation differs from the server summary")

    shutil.copytree(report_copy, study / campaign / "reports", dirs_exist_ok=True)
    verified_record = study / "control" / (prefix + "-verified.json")
    verification = dict(
        run_id=run["run_id"],
        attempt_number=number,
        order_index=run["order_index"],
        stage=run.get("stage"),
        campaign=campaign,
        state=receipt["state"],
        success=receipt["state"] == "success",
        bundle_verified=True,
        summary_byte_identical=True,
        attempt_archive=str(attempt_archive.relative_to(study)),
        report_archive=str(report_archive.relative_to(study)),
        summary_sha256=receipt["summary_sha256"],
        saved_locally_utc=datetime.now(timezone.utc).isoformat(),
    )
    if verified_record.exists():
        prior = read_json(verified_record)
        if any(
            prior.get(key) != verification[key]
            for key in (
                "run_id",
                "state",
                "summary_sha256",
                "bundle_verified",
                "summary_byte_identical",
            )
        ):
            raise ValueError("Existing local verification receipt changed")
    else:
        write_new(verified_record, verification)
    return rebuilt


def _run_stage(
    study, transport, selected, retry_runs, continuation=None, *, deadline=None
):
    """Finish a stage; return None when its next policy block exceeds the time window."""
    control = study / "control"
    campaign, stage = selected["campaign"], selected["stage"]
    local = frozen_report(study, campaign)
    remote = transport.request("report", campaign, campaign_id=selected["campaign_id"])
    if local["plan"] != remote["plan"]:
        raise ValueError("Local and server frozen plans differ")

    deferred = set()
    continuation_options = {}
    if (
        continuation
        and continuation["review"]["campaign_id"] == selected["campaign_id"]
    ):
        deferred = deferred_runs(local["plan"], local["report"], continuation["review"])
        remote_deferred = deferred_runs(
            remote["plan"], remote["report"], continuation["review"]
        )
        if deferred != remote_deferred:
            raise ValueError("Local and server deferred run states differ")

        if deferred & retry_runs:
            raise ValueError("A deferred run cannot also be requested as a retry")

        continuation_options["controller_sha256"] = continuation["controller_sha256"]

    stage_deferred = sorted(deferred & {run["run_id"] for run in selected["runs"]})
    states = {row["run_id"]: row["state"] for row in local["report"]["runs"]}
    active_block = None

    def budget_reached(run):
        if deadline is None or time.monotonic() < deadline:
            return False

        publish_status(
            study,
            state="time_budget_reached",
            phase="between_policy_blocks",
            current_run=None,
            next_run=run["run_id"],
            campaign_complete=False,
            stopped_at_stage_boundary=False,
            stopped_at_block_boundary=True,
        )
        print("TIME_BUDGET_REACHED", campaign, run["run_id"], flush=True)
        return True

    for run in selected["runs"]:
        if run["run_id"] in deferred:
            print("DEFERRED", campaign, run["run_id"], flush=True)
            continue

        prefix = f"{campaign}-{run['order_index'] + 1:03d}-{run['run_id']}"
        attempts = attempts_for(study / campaign, run["run_id"])
        if len(attempts) > 1:
            prefix += f"-attempt-{len(attempts):04d}"

        markers = [control / (prefix + "-verified.json")]
        if campaign == "principal" and len(attempts) <= 1:
            markers.append(
                control / f"{run['order_index'] + 1:03d}-{run['run_id']}-verified.json"
            )

        verified = any(
            path.exists()
            and all(
                read_json(path).get(key) is True
                for key in (
                    "success",
                    "bundle_verified",
                    "summary_byte_identical",
                )
            )
            for path in markers
        )
        if states[run["run_id"]] == "success" and verified:
            continue

        retry = run["run_id"] in retry_runs
        if states[run["run_id"]] not in {"pending", "success"} and not retry:
            raise RuntimeError(
                "Review retained incomplete or invalid work before resuming"
            )

        completed = sum(
            states[item["run_id"]] == "success" for item in selected["runs"]
        )
        publish_status(
            study,
            state="running",
            phase="checking_pool",
            campaign=campaign,
            stage=stage or campaign,
            current_run=run["run_id"],
            stage_target=len(selected["runs"]),
            selected_run_target=len(selected["runs"]) - len(stage_deferred),
            deferred_run_ids=stage_deferred,
            accepted_and_locally_verified=completed,
            controller="scripts/run_study.py",
        )
        config = read_json(
            study
            / campaign
            / next(
                item["config"]
                for item in local["plan"]["conditions"]
                if item["id"] == run["condition_id"]
            )
        )
        remote_states = {
            row["run_id"]: row["state"] for row in remote["report"]["runs"]
        }
        remote_state = remote_states[run["run_id"]]
        if remote_state == "pending" or (retry and remote_state != "success"):
            block = (run["repetition"], run["pair_key"])
            if block != active_block and budget_reached(run):
                return None

            pool_records = transport.require_idle(config)
            checked_at = datetime.now(timezone.utc)
            filename = (
                f"{campaign}-{run['run_id']}-pool-check-"
                f"{checked_at.strftime('%Y%m%dT%H%M%S%fZ')}.json"
            )
            write_new(
                study / "control" / filename,
                dict(
                    campaign_id=selected["campaign_id"],
                    run_id=run["run_id"],
                    checked_utc=checked_at.isoformat(),
                    hosts=pool_records,
                ),
            )
            if block != active_block and budget_reached(run):
                return None

            active_block = block
        elif remote_state == "unfinished":
            raise RuntimeError(
                "A server attempt remains unfinished; no job was restarted"
            )

        print("RUN_OR_COLLECT", campaign, run["run_id"], flush=True)
        publish_status(study, state="running", phase="running_or_collecting")
        retry_options = dict(retry_incomplete=True) if retry else {}
        receipt = transport.request(
            "attempt",
            campaign,
            run_id=run["run_id"],
            campaign_id=selected["campaign_id"],
            **retry_options,
            **continuation_options,
        )
        publish_status(study, state="running", phase="copying_and_verifying")
        report = checkpoint_attempt(study, transport, campaign, run, receipt)
        if receipt["state"] != "success":
            raise RuntimeError("Run failed; evidence saved locally and batch stopped")

        states = {row["run_id"]: row["state"] for row in report["runs"]}
        remote["report"] = report
        completed = sum(
            states[item["run_id"]] == "success" for item in selected["runs"]
        )
        finished_run = next(
            row for row in report["runs"] if row["run_id"] == run["run_id"]
        )
        publish_status(
            study,
            state="running",
            phase="checkpoint_saved",
            current_run=None,
            last_run=run["run_id"],
            accepted_and_locally_verified=completed,
            last_complete_job_seconds=finished_run["complete_job_seconds"],
            last_locally_verified_utc=datetime.now(timezone.utc).isoformat(),
        )
        print("SAVED_LOCALLY", campaign, run["run_id"], flush=True)

    label = stage or "evaluation"
    ending = (
        "checkpoint-" + continuation["controller_sha256"][:16]
        if stage_deferred
        else "complete"
    )
    archive = study / "bundles" / f"{campaign}-{label}-{ending}.tar.gz"
    if archive.exists():
        verify_bundle(archive)
    else:
        description = transport.request(
            "checkpoint" if stage_deferred else "bundle",
            campaign,
            stage=stage,
            campaign_id=selected["campaign_id"],
            **continuation_options,
        )
        archive = fetch_archive(study, transport, description)
        verify_bundle(archive, directory=study / campaign)

    complete = not stage_deferred
    message = (
        "STAGE_COMPLETE_SAVED_AND_VERIFIED"
        if complete
        else "SELECTION_SAVED_CAMPAIGN_INCOMPLETE"
    )
    print(message, campaign, label, flush=True)
    publish_status(
        study,
        state="running",
        phase="stage_saved" if complete else "selection_saved",
        campaign=campaign,
        stage=stage or campaign,
        stage_target=len(selected["runs"]),
        accepted_and_locally_verified=len(selected["runs"]) - len(stage_deferred),
        selected_run_target=len(selected["runs"]) - len(stage_deferred),
        deferred_run_ids=stage_deferred,
        campaign_complete=all(state == "success" for state in states.values()),
        stage_bundle=str(archive.relative_to(study)),
    )
    return complete


def run_study(
    study,
    transport,
    *,
    campaigns=("principal", "natural"),
    retry_runs=(),
    deferrals=None,
    max_hours=None,
):
    """Continue the frozen sequence, optionally bounding new matched-block starts."""
    if max_hours is not None and (
        type(max_hours) not in (int, float)
        or not math.isfinite(max_hours)
        or max_hours <= 0
    ):
        raise ValueError("Maximum hours must be a positive finite number")

    started_utc = datetime.now(timezone.utc)
    deadline = time.monotonic() + 3600 * max_hours if max_hours is not None else None
    deadline_utc = (
        (started_utc + timedelta(hours=max_hours)).isoformat()
        if max_hours is not None
        else None
    )
    study = Path(study).resolve()
    stages = stage_sequence(study, campaigns)
    retry_runs = set(retry_runs)
    for identifier in retry_runs:
        matches = sum(
            run["run_id"] == identifier for stage in stages for run in stage["runs"]
        )
        if matches != 1:
            raise ValueError("Retry run must identify exactly one selected frozen run")

    review = read_deferrals(deferrals) if deferrals is not None else None
    if review is not None:
        matching = [
            stage for stage in stages if stage["campaign_id"] == review["campaign_id"]
        ]
        if not matching:
            raise ValueError("Deferral review does not match a selected campaign")

        local = frozen_report(study, matching[0]["campaign"])
        deferred = deferred_runs(local["plan"], local["report"], review)
        if retry_runs & deferred:
            raise ValueError("A deferred run cannot also be requested as a retry")

    control = study / "control"
    control.mkdir(exist_ok=True)
    with (control / "controller.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("Another study controller is running") from None

        (control / "controller.pid").write_text(str(os.getpid()) + "\n")
        publish_status(
            study,
            state="running",
            phase="validating_campaigns",
            error=None,
            current_run=None,
            stopped_at_stage_boundary=False,
            stopped_at_block_boundary=False,
            next_run=None,
            time_budget_hours=max_hours,
            time_budget_started_utc=started_utc.isoformat(),
            time_budget_deadline_utc=deadline_utc,
            controller="scripts/run_study.py",
            campaign_complete=False,
            deferred_run_ids=[],
        )
        try:
            continuation = None
            if review is not None:
                continuation = transport.prepare_continuation(
                    study, deferrals, matching[0]["campaign"]
                )
                if continuation["review"] != review:
                    raise ValueError(
                        "Deferral review changed while capturing the controller"
                    )

            for selected in stages:
                complete = _run_stage(
                    study,
                    transport,
                    selected,
                    retry_runs,
                    continuation,
                    deadline=deadline,
                )
                if complete is None:
                    return

                if not complete:
                    publish_status(
                        study,
                        state="study_incomplete",
                        phase="selected_runs_finished",
                        current_run=None,
                        stopped_at_stage_boundary=True,
                    )
                    return

            publish_status(
                study,
                state="study_complete",
                phase="finished",
                current_run=None,
                stopped_at_stage_boundary=True,
                campaign_complete=True,
            )
        except BaseException as error:
            publish_status(
                study, state="stopped_error", error=str(error), current_run=None
            )
            raise
