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
from contextlib import contextmanager
from contextvars import ContextVar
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
from spark_llm_summarization.experiments.storage import copy_file_atomic
from spark_llm_summarization.experiments.result_backup import BackupError
from spark_llm_summarization.experiments.study_remote import (
    deferred_runs,
    read_deferrals,
)

HELPER = Path(__file__).with_name("study_remote.py")
VALIDATION_HELPER = Path(__file__).with_name("validation_cache.py")
RAW_CACHE_HELPER = Path(__file__).with_name("raw_cache.py")
STORAGE_HELPER = Path(__file__).with_name("storage.py")
STATUS_MIRROR = ContextVar("study_status_mirror", default=None)
POOL_POLL_SECONDS = 30


def raw_cache_program():
    """Carry the storage guard with adapters used by older frozen packages."""
    return (
        "STORAGE_SOURCE = " + repr(STORAGE_HELPER.read_text()) + "\n"
        + RAW_CACHE_HELPER.read_text()
    )


class PoolBusy(RuntimeError):
    """A healthy configured pool is occupied; retain its latest probe records."""

    def __init__(self, message: str, records: list[dict]):
        super().__init__(message)
        self.records = records


class WorkerRuntimeUnavailable(RuntimeError):
    """An idle worker cannot import its configured inference dependencies."""

    def __init__(self, message: str, records: list[dict]):
        super().__init__(message)
        self.records = records


def checkpoint_program(
    options, *, source=None, validation_source=None, raw_cache_source=None
):
    """Carry checkpoint orchestration separately from the frozen campaign package."""
    source = HELPER.read_text() if source is None else source
    validation_source = (
        VALIDATION_HELPER.read_text()
        if validation_source is None
        else validation_source
    )
    raw_cache_source = (
        raw_cache_program() if raw_cache_source is None else raw_cache_source
    )
    return (
        "import sys\n"
        + "sys.argv = ['study_remote', "
        + repr(json.dumps(options))
        + "]\n"
        + "VALIDATION_SOURCE = "
        + repr(validation_source)
        + "\n"
        + "RAW_CACHE_SOURCE = "
        + repr(raw_cache_source)
        + "\n"
        + source
    )


def seed_local_campaigns(
    study: str | Path, snapshot: str | Path, *, inputs=()
) -> list[str]:
    """Seed missing working campaigns from an already verified study snapshot.

    Existing matching campaigns keep their local attempts and receipts. A new
    copy is published only after its complete payload matches the snapshot.
    """
    study, snapshot = Path(study).resolve(), Path(snapshot).resolve()
    seeded = []
    for name in inputs:
        relative = Path(name)
        if relative.is_absolute() or ".." in relative.parts:
            raise ValueError("Study declarations need relative paths without traversal")

        source, destination = snapshot / name, study / name
        if not source.resolve().is_relative_to(snapshot) or source.is_symlink():
            raise ValueError("Study declarations must stay within the snapshot")

        if not destination.resolve().is_relative_to(study):
            raise ValueError("Local study declarations must stay under the study")

        checksum = file_sha256(source)
        if destination.exists():
            if destination.is_symlink() or file_sha256(destination) != checksum:
                raise ValueError(f"Local study declaration differs: {name}")

            continue

        destination.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix=".input-seed-", dir=study) as temporary:
            staged = Path(temporary) / "declaration"
            shutil.copyfile(source, staged)
            if file_sha256(staged) != checksum:
                raise ValueError(f"Study declaration changed while copying: {name}")

            os.link(staged, destination)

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

    def __init__(
        self, server, remote_study, python, key=None, *, on_server: bool = False,
        execution_backend: str = "spark_standalone",
    ):
        self.server = server
        self.study = str(remote_study)
        self.python = str(python)
        self.on_server = on_server
        self.execution_backend = execution_backend
        self.queue_controller_sha256 = None
        if execution_backend == "gpu_submit" and on_server:
            pointer = Path(self.study) / "control/queue-controller.json"
            if pointer.is_file():
                self.queue_controller_sha256 = file_sha256(pointer)
        self.source = HELPER.read_text()
        self.validation_source = VALIDATION_HELPER.read_text()
        self.raw_cache_source = raw_cache_program()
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
        if self.execution_backend != "spark_standalone":
            options["execution_backend"] = self.execution_backend

        if self.queue_controller_sha256 is not None:
            options["queue_controller_sha256"] = self.queue_controller_sha256
        command = shlex.join([str(python or self.python), "-"])
        program = checkpoint_program(
            options, source=self.source, validation_source=self.validation_source,
            raw_cache_source=self.raw_cache_source,
        )
        arguments = ["ssh", *self.options, server or self.server, command]
        if self.on_server and (server is None or server == self.server):
            arguments = [str(python or self.python), "-"]

        result = subprocess.run(
            arguments,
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
        if self.on_server:
            shutil.copyfile(source, destination)
            return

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
                if self.on_server:
                    shutil.copyfile(
                        str(description["archive"]) + suffix,
                        str(Path(prepared["directory"]) / "controller.tar.gz") + suffix,
                    )
                    continue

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
        if self.execution_backend == "gpu_submit":
            if config["execution"]["gpu_workers"] != 1:
                raise ValueError("Queued execution requires one GPU")

            return [dict(host=config["spark"]["driver_host"], allocation="gpu-submit",
                         readiness="checked_inside_allocation")]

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
                runtime_packages=config["runtime"]["packages"],
                java_home=spark.get("java_home"),
                master=spark.get("master"),
            )

        with ThreadPoolExecutor(max_workers=len(spark["expected_hosts"])) as pool:
            records = list(pool.map(probe, spark["expected_hosts"]))

        master = next(record for record in records if "workers" in record)
        alive = {
            worker["host"].split(".")[0]
            for worker in master["workers"]
            if worker["state"] == "ALIVE"
        }
        expected = {host.split(".")[0] for host in spark["expected_hosts"]}
        if alive != expected:
            raise RuntimeError("The configured Spark worker pool changed")

        if any(record["gpu_applications"] for record in records):
            raise PoolBusy("A GPU is occupied before submission", records)

        if master["active_applications"] or any(
            worker["cores_used"] for worker in master["workers"]
        ):
            raise PoolBusy("The existing Spark pool is busy", records)

        unavailable = [
            record["host"]
            for record in records
            if record.get("runtime", {}).get("ok") is not True
        ]
        if unavailable:
            raise WorkerRuntimeUnavailable(
                "Worker runtime check failed: " + ", ".join(unavailable), records
            )

        return records


def _wait_for_pool(study, transport, config, run_id, *, deadline=None):
    """Wait for idle, importable workers; transport and pool-identity errors stop work."""
    started = None
    started_utc = None
    while True:
        if deadline is not None and time.monotonic() >= deadline:
            return None

        try:
            records = transport.require_idle(config)
        except (PoolBusy, WorkerRuntimeUnavailable) as error:
            phase = "waiting_for_pool"
            if isinstance(error, WorkerRuntimeUnavailable):
                phase = "waiting_for_worker_runtime"

            if started is None:
                started = time.monotonic()
                started_utc = datetime.now(timezone.utc).isoformat()
                print("WAITING_FOR_POOL", run_id, str(error), flush=True)

            publish_status(
                study,
                state="running",
                phase=phase,
                current_run=None,
                next_run=run_id,
                pool_wait=dict(
                    started_utc=started_utc,
                    elapsed_seconds=time.monotonic() - started,
                    reason=str(error),
                    hosts=error.records,
                ),
            )
            delay = POOL_POLL_SECONDS
            if deadline is not None:
                delay = min(delay, max(0, deadline - time.monotonic()))

            time.sleep(delay)
            continue

        if started is not None:
            print("POOL_AVAILABLE", run_id, flush=True)
            publish_status(
                study,
                state="running",
                phase="checking_pool",
                current_run=run_id,
                next_run=None,
                pool_wait=None,
            )

        return records


def frozen_report(study, campaign, *, full_audit=False):
    """Check local evidence with its retained package, bypassing reuse for audits."""
    options = dict(
        operation="report", study=str(study), campaign=campaign, full_audit=full_audit
    )
    result = subprocess.run(
        [sys.executable, "-c", checkpoint_program(options)],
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


@contextmanager
def _mirror_server_status(transport):
    """Expose server-hosted progress to existing remote status and collection guards."""
    mirror = None
    if getattr(transport, "on_server", False):
        mirror = Path(transport.study) / "status.json"

    token = STATUS_MIRROR.set(mirror)
    try:
        yield
    finally:
        STATUS_MIRROR.reset(token)


def publish_status(study, **fields):
    path = study / "status.json"
    record = read_json(path) if path.exists() else {}
    record.update(
        fields,
        controller_pid=os.getpid(),
        updated_utc=datetime.now(timezone.utc).isoformat(),
    )
    paths = [path]
    if STATUS_MIRROR.get() is not None:
        paths.append(STATUS_MIRROR.get())

    for destination in paths:
        handle, temporary = tempfile.mkstemp(prefix=".status-", dir=destination.parent)
        with os.fdopen(handle, "wb") as stream:
            stream.write(json_bytes(record))

        os.replace(temporary, destination)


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

    reports = study / campaign / "reports"
    reports.mkdir(exist_ok=True)
    for source in sorted(report_copy.iterdir(), key=lambda path: path.name == "summary.json"):
        if not source.is_file() or source.is_symlink():
            raise ValueError("Checkpoint reports must contain ordinary files")

        copy_file_atomic(source, reports / source.name)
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


def _audit_campaign(study, transport, selected):
    """Require uncached local/server agreement before publishing a stage checkpoint."""
    campaign, stage = selected["campaign"], selected["stage"]
    label = stage or "evaluation"
    publish_status(study, state="running", phase="auditing_campaign", current_run=None)
    remote = transport.request(
        "report", campaign, campaign_id=selected["campaign_id"], full_audit=True
    )
    local = frozen_report(study, campaign, full_audit=True)
    if local["plan"] != remote["plan"] or json_bytes(local["report"]) != json_bytes(
        remote["report"]
    ):
        raise ValueError("Full campaign audit differs between local and server evidence")

    summary = study / campaign / "reports/summary.json"
    if json_bytes(local["report"]) != summary.read_bytes():
        raise ValueError("Full campaign audit differs from the collected summary")

    audited_at = datetime.now(timezone.utc)
    write_new(
        study / "control" / f"{campaign}-{label}-audit-{audited_at:%Y%m%dT%H%M%S%fZ}.json",
        dict(
            campaign_id=selected["campaign_id"],
            plan_sha256=file_sha256(study / campaign / "plan.json"),
            stage=stage,
            full_validation=True,
            local_and_server_reports_identical=True,
            summary_sha256=file_sha256(summary),
            audited_utc=audited_at.isoformat(),
        ),
    )


def _run_stage(
    study,
    transport,
    selected,
    retry_runs,
    continuation=None,
    *,
    deadline=None,
    backup=None,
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
        proof = next((path for path in markers if path.is_file()), None)
        if backup is not None and proof is not None:
            _backup_checkpoint(study, backup, campaign, run, proof)

        if run["run_id"] in deferred:
            print("DEFERRED", campaign, run["run_id"], flush=True)
            continue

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

            if backup is not None and hasattr(backup, "before_run"):
                publish_status(
                    study,
                    phase="checking_upload_budget",
                    upload_queue=backup.status(),
                )
                backup.before_run()

            pool_records = _wait_for_pool(
                study,
                transport,
                config,
                run["run_id"],
                deadline=deadline if block != active_block else None,
            )
            if pool_records is None:
                budget_reached(run)
                return None

            checked_at = datetime.now(timezone.utc)
            filename = (
                f"{campaign}-{run['run_id']}-pool-check-"
                f"{checked_at.strftime('%Y%m%dT%H%M%S%fZ')}.json"
            )
            upload_state = {}
            if backup is not None and hasattr(backup, "before_run"):
                upload_state["upload_queue"] = backup.status()

            write_new(
                study / "control" / filename,
                dict(
                    campaign_id=selected["campaign_id"],
                    run_id=run["run_id"],
                    checked_utc=checked_at.isoformat(),
                    hosts=pool_records,
                    **upload_state,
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
        if backup is not None:
            number = receipt.get("attempt_number", 1)
            saved_prefix = f"{campaign}-{run['order_index'] + 1:03d}-{run['run_id']}"
            if number > 1:
                saved_prefix += f"-attempt-{number:04d}"

            proof = control / (saved_prefix + "-verified.json")
            _backup_checkpoint(study, backup, campaign, run, proof)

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
    compact = backup is not None and getattr(backup, "cleanup_raw", False)
    if compact and hasattr(backup, "drain"):
        backup.drain()

    _audit_campaign(study, transport, selected)
    ending = (
        "checkpoint-" + continuation["controller_sha256"][:16]
        if stage_deferred
        else "complete"
    )
    archive = study / "bundles" / f"{campaign}-{label}-{ending}.tar.gz"
    if not compact:
        if archive.exists():
            verify_bundle(archive)
        else:
            from spark_llm_summarization.experiments.raw_cache import RawResultCache

            with RawResultCache(study, campaign).materialize_campaign():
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
    if backup is not None:
        _save_cloud_backup(study, backup.stage, campaign, label, complete)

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


def _save_cloud_backup(study, save, *arguments):
    """Publish upload progress and keep a failed backup distinct from GPU failure."""
    publish_status(study, phase="uploading_backup", backup_state="uploading")
    try:
        saved = save(*arguments)
    except BackupError as error:
        publish_status(study, backup_state="failed", backup_error=str(error))
        raise

    publish_status(
        study,
        backup_state="queued" if saved.get("queued") else "verified",
        backup_error=None,
        backup_destination=saved["destination"],
    )
    return saved


def _backup_checkpoint(study, backup, campaign, run, proof):
    """Record verified uploads or durable pending requests without confusing them."""
    saved = _save_cloud_backup(study, backup.checkpoint, campaign, run, proof)
    if saved.get("queued"):
        publish_status(study, last_queued_run=run["run_id"], upload_queue=backup.status())
        print("BACKUP_QUEUED", campaign, run["run_id"], flush=True)
        return

    publish_status(study, last_uploaded_run=run["run_id"])
    cleanup = getattr(backup, "last_cleanup", None)
    if cleanup is not None:
        publish_status(study, last_archive_cleanup=cleanup)

    raw_cleanup = getattr(backup, "last_raw_cleanup", None)
    if raw_cleanup is not None:
        publish_status(study, last_raw_cleanup=raw_cleanup)
    print("BACKUP_VERIFIED", campaign, run["run_id"], flush=True)


def run_study(
    study,
    transport,
    *,
    campaigns=("principal", "natural"),
    retry_runs=(),
    deferrals=None,
    max_hours=None,
    backup=None,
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
    with (
        (control / "controller.lock").open("a") as lock,
        _mirror_server_status(transport),
    ):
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
            pool_wait=None,
        )
        try:
            if backup is not None and hasattr(backup, "start"):
                backup.start()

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
                if backup is not None:
                    _save_cloud_backup(
                        study, backup.frozen_inputs, selected["campaign"]
                    )

                complete = _run_stage(
                    study,
                    transport,
                    selected,
                    retry_runs,
                    continuation,
                    deadline=deadline,
                    backup=backup,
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

            if backup is not None and getattr(backup, "deferred", False):
                publish_status(
                    study, phase="waiting_for_backup", upload_queue=backup.status()
                )
                backup.drain()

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
        finally:
            if backup is not None and hasattr(backup, "close"):
                backup.close()
                publish_status(study, upload_queue=backup.status())
