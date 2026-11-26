"""Durable per-run cloud uploads alongside sequential, locally validated jobs."""

import fcntl
import errno
from datetime import datetime, timezone
import os
from pathlib import Path
import re
import shutil
import tempfile
import threading
import time

from spark_llm_summarization.artifacts import (
    file_sha256,
    fingerprint,
    json_bytes,
    read_json,
    write_new,
)
from spark_llm_summarization.experiments.result_backup import (
    BackupError,
    BackupTransferError,
)
from spark_llm_summarization.experiments.runner import load_campaign
from spark_llm_summarization.experiments.storage import (
    available_bytes,
    require_writable,
    StorageUnavailable,
)


class UploadQueue:
    """Keep immutable requests and acknowledgments outside frozen campaign files.

    One worker owns the uploader. It never submits GPU work or writes controller
    status. Transfer failures retry; integrity errors block new admissions.
    Deferred mode retries only between jobs and snapshots mutable stage reports.
    Background mode drains each stage before its reports are published.
    """

    def __init__(
        self,
        backup,
        *,
        reserve_bytes: int,
        max_pending_bytes: int,
        source_directory: Path,
        retry_seconds: float = 30,
        background: bool = True,
    ):
        if reserve_bytes <= 0 or max_pending_bytes <= 0 or retry_seconds <= 0:
            raise ValueError("Upload queue budgets and retry interval must be positive")

        if not background and getattr(backup, "cleanup_raw", False):
            raise ValueError("Deferred uploads require retaining local raw results")

        self.backup = backup
        self.study = backup.study
        self.directory = self.study / "control/upload-queue"
        self.directory.mkdir(parents=True, exist_ok=True)
        for name in ("requests", "completed", "attempts"):
            (self.directory / name).mkdir(exist_ok=True)

        binding = dict(format_version=1, study=str(self.study), remote=backup.remote)
        path = self.directory / "binding.json"
        if path.exists():
            if path.is_symlink() or read_json(path) != binding:
                raise BackupError("Pending uploads are bound to another destination")
        else:
            write_new(path, binding)

        self.reserve_bytes = reserve_bytes
        self.max_pending_bytes = max_pending_bytes
        self.disk_directories = tuple(
            dict.fromkeys((self.study, Path(source_directory).resolve()))
        )
        self.retry_seconds = retry_seconds
        self.deferred = not background
        self.condition = threading.Condition()
        self.uploader_lock = threading.Lock()
        self.worker = None
        self.lock = None
        self.stopping = False
        self.active = None
        self.failures = {}
        self.fatal = None
        self.retry_after = 0.0
        self.waiting_for_storage = False
        self.storage_error = None

    def _replace(self, path, record):
        fd, temporary = tempfile.mkstemp(prefix=".queue-", dir=path.parent)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(json_bytes(record))
            os.replace(temporary, path)
        finally:
            Path(temporary).unlink(missing_ok=True)

    @property
    def cleanup_raw(self):
        return self.backup.cleanup_raw

    def _requests(self):
        rows = []
        for path in (self.directory / "requests").glob("*.json"):
            if path.is_symlink():
                raise BackupError("Upload request cannot be a symbolic link")

            record = read_json(path)
            payload = record["payload"]
            if record["sha256"] != fingerprint(payload):
                raise BackupError("Saved upload request changed")

            identity = self._identity(payload)
            if fingerprint(identity) != path.stem:
                raise BackupError("Upload request identity changed")

            rows.append((path.stem, record))

        return sorted(rows, key=lambda item: item[1]["payload"]["sequence"])

    @staticmethod
    def _identity(payload):
        operation = payload.get("operation", "checkpoint")
        if operation == "checkpoint":
            keys = ("campaign", "run_id", "attempt_number", "proof_sha256")
        elif operation == "frozen_inputs":
            keys = ("operation", "campaign", "plan_sha256")
        elif operation == "publication":
            keys = ("operation", "suffix", "files", "metadata")
        else:
            raise BackupError("Unknown queued upload operation")
        return {key: payload[key] for key in keys}

    @staticmethod
    def _verified_receipt(payload, receipt):
        if receipt.get("verification") != "rclone_check_download" or not receipt.get(
            "verified_utc"
        ):
            return False
        operation = payload.get("operation", "checkpoint")
        if operation == "checkpoint":
            return all(
                receipt.get(key) == payload[key]
                for key in ("run_id", "campaign", "attempt_number")
            )
        if operation == "frozen_inputs":
            return (
                receipt.get("campaign") == payload["campaign"]
                and receipt.get("kind") == "frozen_campaign"
            )
        return receipt.get("files") == payload["files"] and all(
            receipt.get(key) == value for key, value in payload["metadata"].items()
        )

    def _completed(self, identifier, request):
        path = self.directory / "completed" / (identifier + ".json")
        if not path.exists():
            return False

        record = read_json(path)
        receipt = record["receipt"]
        if (
            path.is_symlink()
            or record["request_sha256"] != request["sha256"]
            or record["receipt_sha256"] != fingerprint(receipt)
            or not self._verified_receipt(request["payload"], receipt)
        ):
            raise BackupError("Saved upload acknowledgment changed")

        return True

    def _pending(self):
        return [
            (key, row) for key, row in self._requests() if not self._completed(key, row)
        ]

    def status(self):
        with self.condition:
            try:
                pending = self._pending()
                requests = self._requests()
                completed = len(requests) - len(pending)
            except (OSError, ValueError, KeyError, BackupError) as error:
                return dict(pending_runs=None, integrity_error=str(error))

            return dict(
                pending_runs=sum(
                    row["payload"].get("operation", "checkpoint") == "checkpoint"
                    for _, row in pending
                ),
                pending_operations=len(pending),
                completed_runs=sum(
                    row["payload"].get("operation", "checkpoint") == "checkpoint"
                    for key, row in requests
                    if self._completed(key, row)
                ),
                completed_operations=completed,
                pending_archive_bytes=sum(
                    row["payload"]["archive_bytes"] for _, row in pending
                ),
                active_run=self.active,
                failed_requests={key: value[0] for key, value in self.failures.items()},
                integrity_error=self.fatal,
                last_archive_cleanup=getattr(self.backup, "last_cleanup", None),
                last_raw_cleanup=getattr(self.backup, "last_raw_cleanup", None),
                reserve_bytes=self.reserve_bytes,
                max_pending_archive_bytes=None
                if self.deferred
                else self.max_pending_bytes,
                scheduling="between_jobs" if self.deferred else "background",
                waiting_for_storage=self.waiting_for_storage,
                storage_error=self.storage_error,
            )

    def _save_status(self):
        self._replace(self.directory / "status.json", self.status())

    def start(self):
        with self.condition:
            if self.stopping:
                raise BackupError(
                    "Create a fresh upload queue when resuming a stopped controller"
                )
            if self.lock is not None:
                return

            self.lock = (self.directory / "worker.lock").open("a+")
            try:
                fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                self.lock.close()
                self.lock = None
                raise BackupError("Another upload worker owns this study") from None

            self._pending()
            if self.deferred:
                return
            self.worker = threading.Thread(
                target=self._work, name="result-uploads", daemon=True
            )
            self.worker.start()

    def close(self):
        with self.condition:
            self.stopping = True
            self.condition.notify_all()
        if self.worker is not None:
            self.worker.join()
        if self.lock is not None:
            self.lock.close()
            self.lock = None

    def checkpoint(self, campaign, run, proof_path):
        if not re.fullmatch(r"[a-zA-Z0-9_-]+", campaign):
            raise BackupError("Invalid queued campaign name")

        proof_path = Path(proof_path).resolve()
        if not proof_path.is_relative_to(self.study / "control"):
            raise BackupError(
                "Queued proof must stay under the controller control directory"
            )

        proof = read_json(proof_path)
        identity = dict(
            campaign=campaign,
            run_id=run["run_id"],
            attempt_number=proof.get("attempt_number", 1),
            proof_sha256=file_sha256(proof_path),
        )
        if (
            proof.get("run_id") != run["run_id"]
            or not proof.get("bundle_verified")
            or not proof.get("summary_byte_identical")
        ):
            raise BackupError(
                "Only locally validated checkpoints can enter the upload queue"
            )

        archive_bytes = 0
        for field in ("attempt_archive", "report_archive"):
            archive = (self.study / proof[field]).resolve()
            if not archive.is_relative_to(self.study / "bundles"):
                raise BackupError(
                    "Queued archive leaves the controller bundles directory"
                )
            if archive.is_file():
                archive_bytes += archive.stat().st_size

        return self._enqueue(
            dict(
                **identity,
                run=dict(run),
                proof=proof_path.relative_to(self.study).as_posix(),
                archive_bytes=archive_bytes,
            )
        )

    def _enqueue(self, payload):
        identifier = fingerprint(self._identity(payload))
        path = self.directory / "requests" / (identifier + ".json")
        with self.condition:
            if not path.exists():
                payload = dict(
                    **payload,
                    sequence=len(self._requests()),
                    enqueued_utc=datetime.now(timezone.utc).isoformat(),
                )
                write_new(path, dict(payload=payload, sha256=fingerprint(payload)))

            request = read_json(path)
            done = self._completed(identifier, request)
            self._save_status()
            self.condition.notify_all()

        if self.deferred and not done:
            self.start()
            self._retry_pending()
            done = self._completed(identifier, request)

        if done:
            return read_json(self.directory / "completed" / (identifier + ".json"))[
                "receipt"
            ]

        return dict(
            destination=self.backup.remote, queued=True, upload_queue=self.status()
        )

    def _work(self):
        try:
            self._work_requests()
        except BaseException as error:
            with self.condition:
                self.fatal = str(error)
                self.active = None
                self.condition.notify_all()

    def _work_requests(self):
        while True:
            with self.condition:
                if self.stopping or self.fatal:
                    return

                try:
                    pending = self._pending()
                except Exception as error:
                    self.fatal = str(error)
                    self.condition.notify_all()
                    return

                eligible = self._eligible(pending)
                if not eligible:
                    self.condition.wait(timeout=0.2)
                    continue

                identifier, request = eligible[0]
                self.active = request["payload"].get("run_id", identifier)
            self._upload_request(identifier, request)

    def _eligible(self, pending):
        now = time.monotonic()
        if self.deferred and now < self.retry_after:
            return []
        return [
            item for item in pending if self.failures.get(item[0], ("", 0))[1] <= now
        ]

    def _retry_pending(self):
        with self.condition:
            if self.fatal:
                raise BackupError(f"Queued upload integrity failure: {self.fatal}")
            if self.stopping:
                raise BackupError("Upload queue is stopped")
            eligible = self._eligible(self._pending())
        if eligible:
            self._upload_request(*eligible[0])
        if self.fatal:
            raise BackupError(f"Queued upload integrity failure: {self.fatal}")

    def _dispatch(self, payload):
        operation = payload.get("operation", "checkpoint")
        if operation == "checkpoint":
            proof_path = self.study / payload["proof"]
            if file_sha256(proof_path) != payload["proof_sha256"]:
                raise BackupError("Queued checkpoint proof changed")
            return self.backup.checkpoint(
                payload["campaign"], payload["run"], proof_path
            )
        if operation == "frozen_inputs":
            path = self.study / payload["campaign"] / "plan.json"
            if file_sha256(path) != payload["plan_sha256"]:
                raise BackupError("Queued frozen plan changed")
            return self.backup.frozen_inputs(payload["campaign"])

        snapshot = self.study / payload["snapshot"]
        paths = [snapshot / name for name in payload["files"]]
        if self.backup._files(paths, relative_to=snapshot) != payload["files"]:
            raise BackupError("Queued report snapshot changed")
        return self.backup._publish(
            payload["suffix"], paths, relative_to=snapshot, **payload["metadata"]
        )

    def _upload_request(self, identifier, request):
        payload = request["payload"]
        label = payload.get("run_id") or payload.get("campaign") or identifier
        started_utc = datetime.now(timezone.utc).isoformat()
        with self.condition:
            self.active = label
            self._save_status()

        error_text = None
        try:
            with self.uploader_lock:
                receipt = self._dispatch(payload)
            if not self._verified_receipt(payload, receipt):
                raise BackupError("Uploader returned an unverified checkpoint")
            with self.condition:
                write_new(
                    self.directory / "completed" / (identifier + ".json"),
                    dict(
                        request_sha256=request["sha256"],
                        receipt_sha256=fingerprint(receipt),
                        receipt=receipt,
                    ),
                )
                self.failures.pop(identifier, None)
        except BaseException as error:
            error_text = str(error) or type(error).__name__
            if not isinstance(error, Exception):
                raise
            with self.condition:
                self.failures[identifier] = (
                    str(error),
                    time.monotonic() + self.retry_seconds,
                )
                if isinstance(error, BackupTransferError):
                    self.retry_after = time.monotonic() + self.retry_seconds
                else:
                    self.fatal = str(error)
        finally:
            with self.condition:
                write_new(
                    self.directory / "attempts" / f"{identifier}-{time.time_ns()}.json",
                    dict(
                        request=identifier,
                        run_id=payload.get("run_id"),
                        operation=payload.get("operation", "checkpoint"),
                        started_utc=started_utc,
                        finished_utc=datetime.now(timezone.utc).isoformat(),
                        error=error_text,
                    ),
                )
                self.active = None
                self._save_status()
                self.condition.notify_all()

    def _storage_ready(self):
        """Pause on quota pressure or unreadable usage instead of admitting work."""
        try:
            free = min(available_bytes(path) for path in self.disk_directories)
            if free < self.reserve_bytes:
                self.storage_error = "Available account or filesystem space is below reserve"
                return False

            for path in self.disk_directories:
                require_writable(path)
        except StorageUnavailable as error:
            self.storage_error = str(error)
            return False
        except OSError as error:
            if error.errno not in (errno.EDQUOT, errno.ENOSPC):
                raise

            self.storage_error = str(error)
            return False

        self.storage_error = None
        return True

    def before_run(self):
        if self.deferred:
            self._before_deferred_run()
            return

        with self.condition:
            while True:
                pending = self._pending()
                if self.fatal:
                    raise BackupError(f"Queued upload integrity failure: {self.fatal}")

                size = sum(row["payload"]["archive_bytes"] for _, row in pending)
                if size < self.max_pending_bytes and self._storage_ready():
                    self.waiting_for_storage = False
                    return

                self.waiting_for_storage = True
                self._save_status()
                self.condition.wait(timeout=1)

    def _before_deferred_run(self):
        while True:
            self._retry_pending()
            with self.condition:
                self.waiting_for_storage = not self._storage_ready()
                self._save_status()
                if not self.waiting_for_storage:
                    return
                self.condition.wait(timeout=1)

    def drain(self):
        if self.deferred:
            while self._pending():
                self._retry_pending()
                with self.condition:
                    if self._pending():
                        self.condition.wait(timeout=0.2)
            return

        with self.condition:
            while self._pending():
                if self.fatal:
                    raise BackupError(
                        "Pending uploads remain unverified; resume the same study after fixing cloud access"
                    )

                self.condition.wait(timeout=0.2)

    def frozen_inputs(self, campaign):
        if self.deferred:
            plan = load_campaign(self.study / campaign)
            return self._enqueue(
                dict(
                    operation="frozen_inputs",
                    campaign=campaign,
                    plan_sha256=file_sha256(self.study / campaign / "plan.json"),
                    archive_bytes=sum(
                        (self.study / campaign / name).stat().st_size
                        for name in plan["files"]
                    ),
                )
            )

        with self.uploader_lock:
            return self.backup.frozen_inputs(campaign)

    def stage(self, campaign, stage, complete):
        if self.deferred:
            publication = self.backup.stage_publication(campaign, stage, complete)
            return self._snapshot_publication(publication)

        self.drain()
        with self.uploader_lock:
            return self.backup.stage(campaign, stage, complete)

    def _snapshot_publication(self, publication):
        files = self.backup._files(publication["paths"])
        identity = dict(
            operation="publication",
            suffix=publication["suffix"],
            files=files,
            metadata=publication["metadata"],
        )
        identifier = fingerprint(identity)
        snapshots = self.directory / "snapshots"
        snapshots.mkdir(exist_ok=True)
        snapshot = snapshots / identifier
        if not snapshot.exists():
            with tempfile.TemporaryDirectory(
                prefix=".reports-", dir=snapshots
            ) as temporary:
                payload = Path(temporary) / "payload"
                payload.mkdir()
                for name in files:
                    destination = payload / name
                    destination.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(self.study / name, destination)
                paths = [payload / name for name in files]
                if self.backup._files(paths, relative_to=payload) != files:
                    raise BackupError(
                        "Stage report changed while taking its upload snapshot"
                    )
                payload.rename(snapshot)
        return self._enqueue(
            dict(
                **identity,
                snapshot=snapshot.relative_to(self.study).as_posix(),
                archive_bytes=sum(value["size_bytes"] for value in files.values()),
            )
        )
