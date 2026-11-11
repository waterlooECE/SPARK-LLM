"""Upload immutable, verified controller checkpoints through rclone."""

from contextlib import contextmanager
from datetime import datetime, timezone
import errno
import os
from pathlib import Path, PurePosixPath
import shutil
import subprocess
import tempfile

from spark_llm_summarization.artifacts import (
    digest,
    file_sha256,
    fingerprint,
    json_bytes,
    read_json,
    write_new,
)
from spark_llm_summarization.experiments.archive_cache import (
    archive_name,
    archived_file,
    reference_path,
)
from spark_llm_summarization.experiments.bundles import create_bundle, verify_bundle
from spark_llm_summarization.experiments.runner import load_campaign
from spark_llm_summarization.experiments.storage import available_bytes, StorageUnavailable
from spark_llm_summarization.experiments.run_mapping import experiment_run_map


class BackupError(RuntimeError):
    """A checkpoint is retained locally but its remote backup is unverified."""


class BackupTransferError(BackupError):
    """A cloud transfer failed while the local checkpoint remains available."""


class ResultBackup:
    """Publish frozen inputs once and existing gzip bundles after each attempt.

    The destination names an already authorized rclone remote. No credentials
    are read into experiment records. Successful receipts bind the destination
    and every uploaded byte; unchanged checkpoints can reuse those receipts.
    """

    def __init__(
        self,
        study: Path,
        remote: str,
        *,
        experiment_number: int | None = None,
        rclone_config: Path | None = None,
        cleanup_archives: bool = False,
        background_uploads: bool = False,
        cleanup_raw: bool = False,
        source_directory: Path | None = None,
        raw_restore_max_bytes: int = 4 * 1024**3,
        reserve_bytes: int = 2 * 1024**3,
    ):
        name, separator, folder = remote.partition(":")
        if (
            not separator
            or not name
            or name.startswith("-")
            or any(character in name for character in "/\\\n\r")
            or "\0" in remote
            or ".." in PurePosixPath(folder).parts
        ):
            raise ValueError("RESULTS_REMOTE must name an rclone remote and folder")

        if shutil.which("rclone") is None:
            raise BackupError("Install rclone on the controller host before resuming")

        if experiment_number is not None and (
            type(experiment_number) is not int or experiment_number < 1
        ):
            raise ValueError("Experiment number must be a positive integer")

        self.rclone_config = Path(rclone_config).resolve() if rclone_config else None
        if self.rclone_config is not None and not self.rclone_config.is_file():
            raise BackupError("The selected rclone configuration file does not exist")

        self.study = Path(study).resolve()
        self.remote = remote.rstrip("/")
        self.experiment_number = experiment_number
        self.cleanup_archives = cleanup_archives or cleanup_raw
        self.background_uploads = background_uploads
        self.cleanup_raw = cleanup_raw
        self.source_directory = (
            Path(source_directory).resolve() if source_directory else None
        )
        self.raw_restore_max_bytes = raw_restore_max_bytes
        self.reserve_bytes = reserve_bytes
        self.last_raw_cleanup = None
        if cleanup_raw and self.source_directory is None:
            raise ValueError("Raw cleanup requires server-hosted original results")

        if cleanup_raw and (
            self.source_directory.is_relative_to(self.study)
            or self.study.is_relative_to(self.source_directory)
        ):
            raise ValueError("Raw cleanup needs separate controller and driver directories")

        self.last_cleanup = None
        self.control = self.study / "control/backups"
        self.control.mkdir(parents=True, exist_ok=True)
        self.frozen = {}
        self.mappings = {}

    def _rclone(self, *arguments: str) -> None:
        command = ["rclone"]
        if self.rclone_config is not None:
            command.extend(["--config", str(self.rclone_config)])

        limits = []
        if self.background_uploads:
            limits = ["--transfers", "1", "--checkers", "1", "--bwlimit", "8M"]
            nice = shutil.which("nice")
            if nice:
                command = [nice, "-n", "10", *command]

        try:
            subprocess.run(
                [
                    *command,
                    *arguments,
                    *limits,
                    "--retries", "3",
                    "--low-level-retries", "3",
                ],
                stdin=subprocess.DEVNULL,
                check=True,
                timeout=3600,
            )
        except (
            OSError,
            subprocess.CalledProcessError,
            subprocess.TimeoutExpired,
        ) as error:
            raise BackupTransferError(
                "Result upload or download verification failed. Retained results "
                "were not removed; fix rclone access and resume the same study."
            ) from error

    def _files(self, paths: list[Path], *, relative_to: Path | None = None) -> dict:
        files = {}
        for path in paths:
            path = Path(path)
            if path.is_symlink() or not path.is_file():
                raise BackupError(f"Backup input must be a regular file: {path}")

            path = path.resolve()
            if not path.is_relative_to(self.study):
                raise BackupError("Backup inputs must stay under the controller study")

            name = path.relative_to(relative_to or self.study).as_posix()
            files[name] = dict(sha256=file_sha256(path), size_bytes=path.stat().st_size)

        return files

    def _publish(
        self,
        suffix: str,
        paths: list[Path],
        *,
        relative_to: Path | None = None,
        **metadata,
    ) -> dict:
        files = self._files(paths, relative_to=relative_to)
        destination = f"{self.remote}/{self.study.name}/{suffix}"
        record = dict(
            format_version=1,
            destination=destination,
            files=files,
            verification="rclone_check_download",
            **metadata,
        )
        receipt = self.control / (fingerprint(record) + ".json")
        if receipt.is_file():
            saved = read_json(receipt)
            if {key: saved.get(key) for key in record} != record:
                raise BackupError("Saved cloud-backup receipt changed")

            return saved

        with tempfile.TemporaryDirectory(
            prefix=".upload-", dir=self.control
        ) as temporary:
            directory = Path(temporary)
            payload, marker = directory / "payload", directory / "marker"
            payload.mkdir()
            marker.mkdir()
            for original in paths:
                name = (
                    original.resolve().relative_to(relative_to or self.study).as_posix()
                )
                target = payload / name
                target.parent.mkdir(parents=True, exist_ok=True)
                os.link(original, target)

            self._rclone("copy", str(payload), destination, "--immutable", "--checksum")
            self._rclone("check", str(payload), destination, "--download", "--one-way")
            if self._files(paths, relative_to=relative_to) != files:
                raise BackupError("Checkpoint files changed during cloud backup")

            marker_path = marker / "upload-complete.json"
            marker_path.write_bytes(json_bytes(record))
            self._rclone("copy", str(marker), destination, "--immutable", "--checksum")
            self._rclone("check", str(marker), destination, "--download", "--one-way")
            record["verified_utc"] = datetime.now(timezone.utc).isoformat()
            marker_path.write_bytes(json_bytes(record))
            marker_path.replace(receipt)

        return record

    def experiment_mapping(self, campaign: str, plan: dict) -> dict:
        """Publish a separate index without changing any existing frozen bundle."""
        content = experiment_run_map(
            plan,
            experiment_number=self.experiment_number,
            read=lambda name: (self.study / campaign / name).read_bytes(),
        )
        checksum = digest(content)
        directory = self.control / plan["campaign_id"] / "index" / checksum
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / "experiment-runs.csv"
        companion = directory / "experiment-runs.csv.sha256"
        for target, data in ((path, content), (companion, (checksum + "\n").encode())):
            if target.exists():
                if target.is_symlink() or target.read_bytes() != data:
                    raise BackupError("Saved experiment-to-run mapping changed")
            else:
                with target.open("xb") as stream:
                    stream.write(data)

        return self._publish(
            f"{plan['campaign_id']}/index/{checksum}",
            [path, companion],
            relative_to=directory,
            kind="experiment_run_map",
            campaign=campaign,
            campaign_id=plan["campaign_id"],
            mapping_sha256=checksum,
        )

    def frozen_inputs(self, campaign: str) -> dict:
        """Back up checksum-validated campaign inputs without caches or attempts."""
        root = self.study / campaign
        plan = load_campaign(root)
        if campaign not in self.mappings:
            self.mappings[campaign] = self.experiment_mapping(campaign, plan)

        if campaign in self.frozen:
            if self.frozen[campaign]["campaign_id"] != plan["campaign_id"]:
                raise BackupError("Frozen campaign identity changed during backup")

            return self.frozen[campaign]

        output = self.control / plan["campaign_id"] / "frozen.tar.gz"
        output.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(
            prefix=".frozen-", dir=self.control
        ) as temporary:
            source = Path(temporary)
            for name in ["plan.json", "plan.sha256", *plan["files"]]:
                target = source / campaign / name
                target.parent.mkdir(parents=True, exist_ok=True)
                os.link(root / name, target)

            for original in (self.study / "checks").rglob("*"):
                if original.is_symlink():
                    raise BackupError("Quality declarations cannot be symbolic links")

                if original.is_file():
                    target = source / original.relative_to(self.study)
                    target.parent.mkdir(parents=True, exist_ok=True)
                    os.link(original, target)

            if output.exists():
                verify_bundle(output, directory=source)
            else:
                create_bundle(source, output)

        self.frozen[campaign] = self._publish(
            f"{plan['campaign_id']}/frozen",
            [output, Path(str(output) + ".sha256")],
            kind="frozen_campaign",
            campaign=campaign,
            campaign_id=plan["campaign_id"],
        )
        return self.frozen[campaign]

    def checkpoint(self, campaign: str, run: dict, proof_path: Path) -> dict:
        """Back up a validated attempt, including failed outcomes and retry history."""
        plan = load_campaign(self.study / campaign)
        proof = read_json(proof_path)
        remote_path = proof_path.with_name(
            proof_path.name.removesuffix("-verified.json") + "-remote.json"
        )
        remote = read_json(remote_path)
        if (
            remote["campaign_id"] != plan["campaign_id"]
            or remote["run_id"] != run["run_id"]
            or proof["run_id"] != run["run_id"]
            or proof["order_index"] != run["order_index"]
            or proof.get("bundle_verified") is not True
            or proof.get("summary_byte_identical") is not True
            or proof["summary_sha256"] != remote["summary_sha256"]
            or proof["state"] != remote["state"]
        ):
            raise BackupError("Cloud backup requires a matching verified checkpoint")

        number = proof.get("attempt_number", 1)
        if type(number) is not int or number < 1:
            raise BackupError("Checkpoint attempt number must be a positive integer")

        if (
            remote.get("attempt_number", 1) != number
            or remote["index"] != run["order_index"] + 1
            or proof.get("campaign", campaign) != campaign
        ):
            raise BackupError("Cloud backup receipt identifies a different attempt")

        paths = [proof_path, remote_path]
        cached_receipts = []
        for field, kind in (
            ("attempt_archive", "attempt" if number == 1 else "attempts"),
            ("report_archive", "reports"),
        ):
            archive = self.study / proof[field]
            expected = remote["bundles"][kind]["sha256"]
            checksum = Path(str(archive) + ".sha256")
            if not archive.exists():
                cached_receipts.append(
                    self._archived_receipt(
                        archive,
                        expected,
                        plan["campaign_id"],
                        run["run_id"],
                        number,
                    )
                )
            elif archive.is_symlink() or file_sha256(archive) != expected:
                raise BackupError("Checkpoint archive differs from its server receipt")

            if checksum.read_text().strip() != expected:
                raise BackupError("Checkpoint checksum differs from its server receipt")

            paths.extend([archive, checksum])

        paths.extend(
            (self.study / "control").glob(
                f"{campaign}-{run['run_id']}-pool-check-*.json"
            )
        )
        frozen = self.frozen_inputs(campaign)
        suffix = f"{plan['campaign_id']}/runs/{run['run_id']}/attempt-{number:04d}"
        if cached_receipts:
            saved = cached_receipts[0]
            if any(record != saved for record in cached_receipts):
                raise BackupError("Evicted archives refer to different checkpoints")

            self._verify_retained_files(saved)
            destination = f"{self.remote}/{self.study.name}/{suffix}"
            if (
                saved["destination"] != destination
                or saved["frozen_inputs"] != frozen["destination"]
            ):
                raise BackupError(
                    "Evicted archives are bound to their original backup destination"
                )

            return self._finish_checkpoint(saved)

        saved = self._publish(
            suffix,
            paths,
            kind="run_checkpoint",
            campaign=campaign,
            campaign_id=plan["campaign_id"],
            run_id=run["run_id"],
            attempt_number=number,
            state=proof["state"],
            frozen_inputs=frozen["destination"],
        )
        return self._finish_checkpoint(saved)

    def _finish_checkpoint(self, receipt: dict) -> dict:
        if self.cleanup_raw and receipt["state"] == "success":
            try:
                self.last_raw_cleanup = self.compact_raw_results(receipt)
            except (OSError, ValueError, KeyError) as error:
                if isinstance(error, OSError) and error.errno in (errno.EDQUOT, errno.ENOSPC):
                    raise BackupTransferError("Raw cleanup is waiting for storage") from error

                raise BackupError(
                    "Raw cleanup stopped; preserve recovery records and resume the same study"
                ) from error

        if self.cleanup_archives and receipt["state"] == "success":
            try:
                self.last_cleanup = self.cleanup_checkpoint_archives(receipt)
            except (OSError, ValueError, KeyError) as error:
                if isinstance(error, OSError) and error.errno in (errno.EDQUOT, errno.ENOSPC):
                    raise BackupTransferError("Archive cleanup is waiting for storage") from error

                raise BackupError(
                    "Archive cache cleanup was interrupted; preserve its records "
                    "and resume the same study without repeating completed work"
                ) from error
        return receipt

    def compact_raw_results(self, receipt: dict) -> dict:
        """Compact matching controller/driver copies after verified restoration."""
        from spark_llm_summarization.experiments.raw_compaction import compact_raw_results

        return compact_raw_results(self, receipt)

    def _receipt_path(self, receipt: dict) -> Path:
        identity = {
            key: value for key, value in receipt.items() if key != "verified_utc"
        }
        path = self.control / (fingerprint(identity) + ".json")
        if path.is_symlink() or not path.is_file() or read_json(path) != receipt:
            raise BackupError(
                "Archive cleanup requires an unchanged saved upload receipt"
            )
        return path

    def _archived_receipt(self, archive, sha256, campaign_id, run_id, number):
        try:
            receipt = archived_file(
                self.study,
                archive,
                sha256=sha256,
                campaign_id=campaign_id,
                run_id=run_id,
                attempt_number=number,
            )
        except (OSError, ValueError, KeyError) as error:
            raise BackupError("Archived checkpoint reference is invalid") from error

        if receipt is None:
            raise BackupError("Checkpoint archive is missing without a cleanup record")
        return receipt

    def _verify_retained_files(self, receipt: dict) -> None:
        self._receipt_path(receipt)
        for name, expected in receipt["files"].items():
            path = self.study / name
            if path.is_symlink() or not path.resolve().is_relative_to(self.study):
                raise BackupError("Checkpoint path leaves the controller study")

            if not path.exists():
                self._archived_receipt(
                    path,
                    expected["sha256"],
                    receipt["campaign_id"],
                    receipt["run_id"],
                    receipt["attempt_number"],
                )
            elif (
                file_sha256(path) != expected["sha256"]
                or path.stat().st_size != expected["size_bytes"]
            ):
                raise BackupError("Retained checkpoint changed after upload")

    @contextmanager
    def _restored_checkpoint(self, receipt: dict):
        self._receipt_path(receipt)
        required = sum(item["size_bytes"] for item in receipt["files"].values())
        if required > self.raw_restore_max_bytes:
            raise BackupError("Checkpoint restoration exceeds its disk budget")

        try:
            free = available_bytes(self.study)
        except StorageUnavailable as error:
            raise BackupTransferError("Backup storage measurement is unavailable") from error

        cleanup_reserve = min(self.reserve_bytes, 16 * 1024**2)
        if free < required + cleanup_reserve:
            raise BackupTransferError("Checkpoint restoration exceeds its disk budget")

        with tempfile.TemporaryDirectory(
            prefix=".restore-check-", dir=self.control
        ) as temporary:
            directory = Path(temporary) / "payload"
            directory.mkdir()
            selection = Path(temporary) / "files"
            selection.write_bytes(
                b"".join(name.encode("utf-8") + b"\0" for name in receipt["files"])
            )
            self._rclone(
                "copy", receipt["destination"], str(directory), "--immutable",
                "--files-from0", str(selection),
            )
            for name, expected in receipt["files"].items():
                path = directory / name
                if (
                    path.is_symlink()
                    or not path.resolve().is_relative_to(directory)
                    or not path.is_file()
                    or file_sha256(path) != expected["sha256"]
                    or path.stat().st_size != expected["size_bytes"]
                ):
                    raise BackupError(
                        "Restored checkpoint differs from the upload receipt"
                    )

                if name.endswith(".tar.gz"):
                    verify_bundle(path)
            yield directory

    def cleanup_checkpoint_archives(self, receipt: dict) -> dict:
        """Evict only redundant controller gzip copies after a verified restoration.

        Raw attempts, checksums, frozen inputs, reports and all attempt/quality
        declarations remain. An interruption can leave a durable reference next
        to an existing archive; resuming finishes the same bounded cleanup.
        """
        if receipt.get("kind") != "run_checkpoint" or receipt.get("state") != "success":
            raise BackupError("Cleanup requires a successful run checkpoint")

        self._verify_retained_files(receipt)
        paths = []
        for name in receipt["files"]:
            if name.startswith("bundles/") and name.endswith(".tar.gz"):
                path = self.study / name
                archive_name(self.study, path)
                if path.exists():
                    paths.append(path)

        if not paths:
            return dict(deleted_archives=[], bytes_reclaimed=0)

        receipt_path = self._receipt_path(receipt)
        with self._restored_checkpoint(receipt):
            self._verify_retained_files(receipt)
            for path in paths:
                name = archive_name(self.study, path)
                reference = dict(
                    format_version=1,
                    archive=name,
                    sha256=receipt["files"][name]["sha256"],
                    campaign_id=receipt["campaign_id"],
                    run_id=receipt["run_id"],
                    attempt_number=receipt["attempt_number"],
                    restored_and_verified=True,
                    upload_receipt=receipt_path.relative_to(self.study).as_posix(),
                    upload_receipt_sha256=file_sha256(receipt_path),
                )
                marker = reference_path(self.study, path)
                if marker.exists():
                    if marker.is_symlink() or read_json(marker) != reference:
                        raise BackupError("Archive cleanup reference changed")
                else:
                    write_new(marker, reference)

            reclaimed = 0
            for path in paths:
                reclaimed += path.stat().st_size
                path.unlink()

        return dict(
            deleted_archives=[
                path.relative_to(self.study).as_posix() for path in paths
            ],
            bytes_reclaimed=reclaimed,
        )

    def restore_archive(self, archive: Path) -> Path:
        """Restore an evicted gzip to its original name without replacing any file."""
        archive = Path(archive)
        marker = read_json(reference_path(self.study, archive))
        receipt = self._archived_receipt(
            archive,
            marker["sha256"],
            marker["campaign_id"],
            marker["run_id"],
            marker["attempt_number"],
        )
        name = archive_name(self.study, archive)
        if archive.exists():
            if file_sha256(archive) != receipt["files"][name]["sha256"]:
                raise BackupError("Existing archive differs from its cloud reference")
            return archive

        with self._restored_checkpoint(receipt) as restored:
            os.link(restored / name, archive)
        return archive

    def stage_publication(self, campaign: str, stage: str, complete: bool) -> dict:
        """Describe the report bytes to publish or snapshot for a deferred upload."""
        plan = load_campaign(self.study / campaign)
        reports = self.study / campaign / "reports"
        paths = [path for path in reports.rglob("*") if path.is_file()]
        paths.extend((self.study / "control").glob(f"{campaign}-{stage}-audit-*.json"))
        identity = fingerprint(self._files(paths))
        return dict(
            suffix=f"{plan['campaign_id']}/stages/{stage}/{identity}",
            paths=paths,
            metadata=dict(
                kind="stage_checkpoint",
                campaign=campaign,
                campaign_id=plan["campaign_id"],
                stage=stage,
                complete=complete,
            ),
        )

    def stage(self, campaign: str, stage: str, complete: bool) -> dict:
        """Preserve final reports and audit receipts without copying raw attempts again."""
        publication = self.stage_publication(campaign, stage, complete)
        return self._publish(
            publication["suffix"], publication["paths"], **publication["metadata"]
        )
