"""Identify deliberately evicted archive copies without treating missing data as valid."""

from pathlib import Path

from spark_llm_summarization.artifacts import file_sha256, fingerprint, read_json


def archive_name(study: Path, archive: Path) -> str:
    """Limit cleanup to ordinary per-run archives in the controller's bundles folder."""
    study = Path(study).resolve()
    archive = Path(archive)
    if archive.is_symlink():
        raise ValueError("Archive cache cannot contain symbolic links")

    relative = archive.resolve().relative_to(study)
    if (
        len(relative.parts) != 2
        or relative.parts[0] != "bundles"
        or not relative.name.endswith(".tar.gz")
    ):
        raise ValueError("Archive cleanup is limited to controller bundles/*.tar.gz")

    return relative.as_posix()


def reference_path(study: Path, archive: Path) -> Path:
    name = archive_name(study, archive)
    return (
        Path(study).resolve() / "control/archive-cache" / (fingerprint(name) + ".json")
    )


def archived_file(
    study: Path,
    archive: Path,
    *,
    sha256: str,
    campaign_id: str,
    run_id: str,
    attempt_number: int,
) -> dict | None:
    """Require a restoration record bound to an unchanged successful upload receipt.

    No receipt means an ordinary missing file, not permission to skip validation.
    This checks archive availability metadata only; raw results still undergo
    the normal execution, quality and analysis checks.
    """
    study = Path(study).resolve()
    name = archive_name(study, archive)
    path = reference_path(study, archive)
    if not path.exists():
        return None

    if path.is_symlink():
        raise ValueError("Archived checkpoint reference cannot be a symbolic link")

    record = read_json(path)
    expected = dict(
        format_version=1,
        archive=name,
        sha256=sha256,
        campaign_id=campaign_id,
        run_id=run_id,
        attempt_number=attempt_number,
        restored_and_verified=True,
    )
    if any(record.get(key) != value for key, value in expected.items()):
        raise ValueError("Archived checkpoint reference differs from the run")

    receipt_path = study / record["upload_receipt"]
    if (
        receipt_path.is_symlink()
        or receipt_path.resolve().parent != study / "control/backups"
        or file_sha256(receipt_path) != record["upload_receipt_sha256"]
    ):
        raise ValueError("Archived checkpoint upload receipt changed")

    receipt = read_json(receipt_path)
    required = dict(
        kind="run_checkpoint",
        campaign_id=campaign_id,
        run_id=run_id,
        attempt_number=attempt_number,
        state="success",
        verification="rclone_check_download",
    )
    if (
        any(receipt.get(key) != value for key, value in required.items())
        or not receipt.get("verified_utc")
        or receipt["files"].get(name, {}).get("sha256") != sha256
    ):
        raise ValueError("Archived checkpoint has no matching verified cloud copy")

    return receipt
