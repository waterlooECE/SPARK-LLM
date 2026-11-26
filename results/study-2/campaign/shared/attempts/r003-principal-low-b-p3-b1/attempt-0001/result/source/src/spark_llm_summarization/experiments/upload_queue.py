"""Durable per-run cloud uploads alongside sequential, locally validated jobs."""

import fcntl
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


class UploadQueue:
    """Keep immutable requests and acknowledgments outside frozen campaign files.

    One worker owns the uploader. It never submits GPU work or writes controller
    status. Transfer failures retry; integrity errors block new admissions.
    Stage boundaries drain the queue before mutable reports are published.
    """

    def __init__(
        self,
        backup,
        *,
        reserve_bytes: int,
        max_pending_bytes: int,
        source_directory: Path,
        retry_seconds: float = 30,
    ):
        if reserve_bytes <= 0 or max_pending_bytes <= 0 or retry_seconds <= 0:
            raise ValueError("Upload queue budgets and retry interval must be positive")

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
        self.condition = threading.Condition()
        self.uploader_lock = threading.Lock()
        self.worker = None
        self.lock = None
        self.stopping = False
        self.active = None
        self.failures = {}
        self.fatal = None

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

            identity = {
                key: payload[key]
                for key in ("campaign", "run_id", "attempt_number", "proof_sha256")
            }
            if fingerprint(identity) != path.stem:
                raise BackupError("Upload request identity changed")

            rows.append((path.stem, record))

        return sorted(rows, key=lambda item: item[1]["payload"]["sequence"])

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
            or receipt.get("run_id") != request["payload"]["run_id"]
            or receipt.get("campaign") != request["payload"]["campaign"]
            or receipt.get("attempt_number") != request["payload"]["attempt_number"]
            or receipt.get("verification") != "rclone_check_download"
            or not receipt.get("verified_utc")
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
                completed = len(self._requests()) - len(pending)
            except (OSError, ValueError, KeyError, BackupError) as error:
                return dict(pending_runs=None, integrity_error=str(error))

            return dict(
                pending_runs=len(pending),
                completed_runs=completed,
                pending_archive_bytes=sum(
                    row["payload"]["archive_bytes"] for _, row in pending
                ),
                active_run=self.active,
                failed_requests={key: value[0] for key, value in self.failures.items()},
                integrity_error=self.fatal,
                last_archive_cleanup=getattr(self.backup, "last_cleanup", None),
                last_raw_cleanup=getattr(self.backup, "last_raw_cleanup", None),
                reserve_bytes=self.reserve_bytes,
                max_pending_archive_bytes=self.max_pending_bytes,
            )

    def _save_status(self):
        self._replace(self.directory / "status.json", self.status())

    def start(self):
        with self.condition:
            if self.stopping:
                raise BackupError(
                    "Create a fresh upload queue when resuming a stopped controller"
                )
            if self.worker is not None:
                return

            self.lock = (self.directory / "worker.lock").open("a+")
            try:
                fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                self.lock.close()
                self.lock = None
                raise BackupError("Another upload worker owns this study") from None

            self._pending()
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

        identifier = fingerprint(identity)
        path = self.directory / "requests" / (identifier + ".json")
        with self.condition:
            if not path.exists():
                archive_bytes = 0
                for field in ("attempt_archive", "report_archive"):
                    archive = (self.study / proof[field]).resolve()
                    if not archive.is_relative_to(self.study / "bundles"):
                        raise BackupError(
                            "Queued archive leaves the controller bundles directory"
                        )
                    if archive.is_file():
                        archive_bytes += archive.stat().st_size

                payload = dict(
                    **identity,
                    run=dict(run),
                    proof=proof_path.relative_to(self.study).as_posix(),
                    archive_bytes=archive_bytes,
                    sequence=len(self._requests()),
                    enqueued_utc=datetime.now(timezone.utc).isoformat(),
                )
                write_new(path, dict(payload=payload, sha256=fingerprint(payload)))

            request = read_json(path)
            done = self._completed(identifier, request)
            self._save_status()
            self.condition.notify_all()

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

                eligible = [
                    item
                    for item in pending
                    if self.failures.get(item[0], ("", 0))[1] <= time.monotonic()
                ]
                if not eligible:
                    self.condition.wait(timeout=0.2)
                    continue

                identifier, request = eligible[0]
                payload = request["payload"]
                self.active = payload["run_id"]
                started_utc = datetime.now(timezone.utc).isoformat()
                self._save_status()

            error_text = None
            try:
                proof_path = self.study / payload["proof"]
                if file_sha256(proof_path) != payload["proof_sha256"]:
                    raise BackupError("Queued checkpoint proof changed")

                with self.uploader_lock:
                    receipt = self.backup.checkpoint(
                        payload["campaign"], payload["run"], proof_path
                    )

                if (
                    receipt.get("verification") != "rclone_check_download"
                    or not receipt.get("verified_utc")
                ):
                    raise BackupError("Uploader returned an unverified checkpoint")

                write_new(
                    self.directory / "completed" / (identifier + ".json"),
                    dict(
                        request_sha256=request["sha256"],
                        receipt_sha256=fingerprint(receipt),
                        receipt=receipt,
                    ),
                )
                with self.condition:
                    self.failures.pop(identifier, None)
            except Exception as error:
                with self.condition:
                    error_text = str(error)
                    self.failures[identifier] = (
                        str(error),
                        time.monotonic() + self.retry_seconds,
                    )
                    if not isinstance(error, BackupTransferError):
                        self.fatal = str(error)
            finally:
                with self.condition:
                    write_new(
                        self.directory
                        / "attempts"
                        / f"{identifier}-{time.time_ns()}.json",
                        dict(
                            request=identifier,
                            run_id=payload["run_id"],
                            started_utc=started_utc,
                            finished_utc=datetime.now(timezone.utc).isoformat(),
                            error=error_text,
                        ),
                    )
                    self.active = None
                    self._save_status()
                    self.condition.notify_all()

    def before_run(self):
        with self.condition:
            while True:
                pending = self._pending()
                if self.fatal:
                    raise BackupError(f"Queued upload integrity failure: {self.fatal}")

                free = min(
                    shutil.disk_usage(path).free for path in self.disk_directories
                )
                size = sum(row["payload"]["archive_bytes"] for _, row in pending)
                if free >= self.reserve_bytes and size < self.max_pending_bytes:
                    return
                if not pending or (self.failures and self.active is None):
                    raise BackupError(
                        "Upload queue paused new jobs: disk reserve or backlog budget reached"
                    )

                self.condition.wait(timeout=0.2)

    def drain(self):
        with self.condition:
            while self._pending():
                if self.fatal or (self.failures and self.active is None):
                    raise BackupError(
                        "Pending uploads remain unverified; resume the same study after fixing cloud access"
                    )

                self.condition.wait(timeout=0.2)

    def frozen_inputs(self, campaign):
        with self.uploader_lock:
            return self.backup.frozen_inputs(campaign)

    def stage(self, *arguments):
        self.drain()
        with self.uploader_lock:
            return self.backup.stage(*arguments)
