"""Recoverable raw-result eviction outside frozen campaign inputs.

This module also runs as a separately captured adapter with older frozen packages.
It uses only the standard library and the original artifact/bundle interfaces.
"""

from contextlib import contextmanager, ExitStack
import fcntl
import os
from pathlib import Path
import subprocess
import tempfile

from spark_llm_summarization.artifacts import (
    file_sha256,
    fingerprint,
    read_json,
    write_new,
)
from spark_llm_summarization.experiments.bundles import (
    extract_bundle,
    result_file_signatures,
    verify_bundle,
)

if "STORAGE_SOURCE" in globals():
    storage_namespace = {"__name__": "checkpoint_storage_guard"}
    exec(globals()["STORAGE_SOURCE"], storage_namespace)
    available_bytes = storage_namespace["available_bytes"]
else:
    from spark_llm_summarization.experiments.storage import available_bytes


def inventory(directory: Path) -> dict:
    """Hash every ordinary evidence file, rejecting links and changing writers."""
    if any(
        path.is_symlink()
        for path in (directory, directory.parent, directory.parent.parent)
    ):
        raise ValueError("Raw evidence directories cannot be symbolic links")

    before = result_file_signatures(directory)
    files = {
        name: dict(sha256=file_sha256(directory / name), size_bytes=signature[3])
        for name, signature in before.items()
    }
    if result_file_signatures(directory) != before:
        raise ValueError("Raw evidence changed while building its inventory")

    return files


def evictable(name: str) -> bool:
    """Retain measurements, summaries, controls, quality and attempt declarations."""
    parts = Path(name).parts
    return (
        len(parts) >= 3
        and parts[0].startswith("attempt-")
        and (
            parts[1:3] in (("result", "raw"), ("result", "source"))
            or parts[1:] == ("result", "corpus.json")
        )
    ) or (len(parts) == 2 and parts[1] == "driver.log")


class RawResultCache:
    """Bind evicted files to verified archives and restore without overwriting.

    Records precede deletion. Only declared evictions may be absent. Restoration
    checks the complete archive and returns files to their original paths for
    existing validators. Context exit removes only unchanged restored files.
    """

    def __init__(self, study: Path, campaign: str):
        self.study = Path(study).resolve()
        self.campaign = self.study / campaign
        if Path(campaign).name != campaign or campaign in {".", ".."}:
            raise ValueError("Raw cache requires a direct campaign directory")

        self.directory = self.study / "control/raw-cache" / campaign
        self.depth = 0
        self.lock = None

    @contextmanager
    def locked(self):
        self.directory.mkdir(parents=True, exist_ok=True)
        if self.depth == 0:
            self.lock = (self.directory / "cache.lock").open("a+")
            fcntl.flock(self.lock, fcntl.LOCK_EX)

        self.depth += 1
        try:
            yield
        finally:
            self.depth -= 1
            if self.depth == 0:
                self.lock.close()
                self.lock = None

    def path(self, run_id):
        if Path(run_id).name != run_id or run_id in {".", ".."}:
            raise ValueError("Invalid raw-cache run identity")

        return self.directory / (run_id + ".json")

    def record(self, run_id):
        path = self.path(run_id)
        if not path.exists():
            return None

        if path.is_symlink():
            raise ValueError("Raw-cache record cannot be a symbolic link")

        saved = read_json(path)
        record = saved["payload"]
        if (
            fingerprint(record) != saved["sha256"]
            or record["run_id"] != run_id
            or record["campaign"] != self.campaign.name
            or record["plan_sha256"] != file_sha256(self.campaign / "plan.json")
            or record["study"] != str(self.study)
        ):
            raise ValueError("Raw-cache identity or frozen plan changed")

        receipt_path = self.study / record["receipt"]
        if (
            receipt_path.is_symlink()
            or receipt_path.resolve().parent != self.study / "control/raw-receipts"
            or file_sha256(receipt_path) != record["receipt_sha256"]
        ):
            raise ValueError("Raw-cache upload receipt changed")

        receipt = read_json(receipt_path)
        if (
            receipt.get("kind") != "run_checkpoint"
            or receipt.get("state") != "success"
            or receipt.get("run_id") != run_id
            or receipt.get("campaign_id")
            != read_json(self.campaign / "plan.json")["campaign_id"]
            or receipt.get("verification") != "rclone_check_download"
            or not receipt.get("verified_utc")
            or receipt["files"].get(record["archive"], {}) != record["archive_file"]
            or any(not evictable(name) for name in record["evicted"])
        ):
            raise ValueError("Raw cache has no matching verified upload")

        self.check(record)
        return record

    def check(self, record):
        directory = self.campaign / "attempts" / record["run_id"]
        current = inventory(directory)
        expected = record["inventory"]
        if (
            current.keys() - expected.keys()
            or expected.keys() - current.keys() - set(record["evicted"])
            or any(expected[name] != value for name, value in current.items())
        ):
            raise ValueError(
                "Retained raw evidence differs from its archived inventory"
            )

    def compact(self, record):
        """Record recoverability before unlinking only identical, declared files."""
        with self.locked():
            path = self.path(record["run_id"])
            wrapped = dict(payload=record, sha256=fingerprint(record))
            if path.exists():
                if read_json(path) != wrapped:
                    raise ValueError("An existing raw-cache record cannot be replaced")
            else:
                self.check(record)
                write_new(path, wrapped)

            checked = self.record(record["run_id"])
            reclaimed = 0
            for name in checked["evicted"]:
                target = self.campaign / "attempts" / record["run_id"] / name
                if target.exists():
                    reclaimed += target.stat().st_size
                    target.unlink()

            return reclaimed

    def _download(self, record, destination):
        settings = read_json(self.study / "control/raw-cache/settings.json")
        receipt = read_json(self.study / record["receipt"])
        command = ["rclone"]
        if settings.get("rclone_config"):
            command.extend(["--config", settings["rclone_config"]])

        try:
            subprocess.run(
                [
                    *command,
                    "copyto",
                    receipt["destination"] + "/" + record["archive"],
                    str(destination),
                    "--immutable",
                    "--retries",
                    "3",
                ],
                check=True,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                timeout=3600,
            )
        except (OSError, subprocess.SubprocessError) as error:
            raise ValueError(
                "Raw restoration failed; fix cloud access and resume without rerunning inference"
            ) from error

        if file_sha256(destination) != record["archive_file"]["sha256"]:
            raise ValueError("Restored raw archive checksum differs")

        Path(str(destination) + ".sha256").write_text(
            record["archive_file"]["sha256"] + "\n"
        )

    def restore_original_archive(self, archive: Path) -> bool:
        """Restore an evicted driver gzip byte-for-byte, never recreate its bytes."""
        archive = Path(archive)
        if archive.resolve().parent != self.study / "bundles" or archive.is_symlink():
            raise ValueError("Original archive must stay in driver bundles")

        archive = archive.resolve()
        relative = archive.relative_to(self.study).as_posix()
        for path in self.directory.glob("*.json"):
            record = self.record(path.stem)
            source = record["original_archives"].get(relative)
            if source is None:
                continue

            receipt = read_json(self.study / record["receipt"])
            expected = receipt["files"][source]
            companion = Path(str(archive) + ".sha256")
            if (
                companion.is_symlink()
                or companion.read_text().strip() != expected["sha256"]
            ):
                raise ValueError("Original archive checksum companion changed")

            if archive.exists():
                if file_sha256(archive) != expected["sha256"]:
                    raise ValueError("Original archive changed")
                return True

            self._require_restore_space(expected["size_bytes"])
            with tempfile.TemporaryDirectory(
                prefix=".archive-restore-", dir=self.directory
            ) as temporary:
                staged = Path(temporary) / archive.name
                self._download(
                    {**record, "archive": source, "archive_file": expected}, staged
                )
                verify_bundle(staged)
                os.link(staged, archive)
            return True

        return False

    def _require_restore_space(self, required: int) -> None:
        settings = read_json(self.study / "control/raw-cache/settings.json")
        if (
            required > settings["max_restore_bytes"]
            or available_bytes(self.study) < required + settings["reserve_bytes"]
        ):
            raise ValueError(
                "Raw restoration exceeds its disk budget; increase available space or restore budget"
            )

    @contextmanager
    def materialize_run(self, run_id):
        """Restore one run's original bytes temporarily, with a disk-space guard."""
        with self.locked():
            record = self.record(run_id)
            if record is None:
                yield
                return

            directory = self.campaign / "attempts" / run_id
            missing = [
                name for name in record["evicted"] if not (directory / name).exists()
            ]
            if not missing:
                yield
                return

            expanded = sum(
                value["size_bytes"] for value in record["inventory"].values()
            )
            required = record["archive_file"]["size_bytes"] + 2 * expanded
            self._require_restore_space(required)

            installed = []
            with tempfile.TemporaryDirectory(
                prefix=".raw-restore-", dir=self.directory
            ) as temporary:
                archive = Path(temporary) / "attempt.tar.gz"
                self._download(record, archive)
                manifest = verify_bundle(archive)
                expected = {
                    name.removeprefix("attempt-0001/")
                    if record["attempt_number"] == 1
                    else name: value
                    for name, value in record["inventory"].items()
                }
                if manifest["files"] != expected:
                    raise ValueError("Restored raw archive inventory differs")

                staged = Path(temporary) / "expanded"
                extract_bundle(archive, staged)
                try:
                    for name in missing:
                        source_name = (
                            name.removeprefix("attempt-0001/")
                            if record["attempt_number"] == 1
                            else name
                        )
                        target = directory / name
                        target.parent.mkdir(parents=True, exist_ok=True)
                        os.link(staged / source_name, target)
                        installed.append(name)

                    self.check(record)
                    yield
                finally:
                    self.check(record)
                    for name in installed:
                        (directory / name).unlink()

    @contextmanager
    def materialize_campaign(self):
        """Restore the selected campaign for existing offline analysis commands.

        Each run is checked before restoration. Every restore also checks the
        remaining free space, so a large analysis fails before exhausting disk.
        """
        with self.locked(), ExitStack() as contexts:
            records = [self.record(path.stem) for path in self.directory.glob("*.json")]
            if not records:
                yield
                return

            expanded = sum(
                sum(value["size_bytes"] for value in row["inventory"].values())
                for row in records
            )
            archive_bytes = sum(row["archive_file"]["size_bytes"] for row in records)
            self._require_restore_space(2 * expanded + archive_bytes)

            for run in read_json(self.campaign / "plan.json")["order"]:
                contexts.enter_context(self.materialize_run(run["run_id"]))

            yield
