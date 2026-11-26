"""Prepare recoverable raw records from an unchanged, verified cloud checkpoint."""

from pathlib import Path
import tempfile

from spark_llm_summarization.artifacts import (
    file_sha256,
    fingerprint,
    json_bytes,
    read_json,
    write_new,
)
from spark_llm_summarization.experiments.bundles import extract_bundle, verify_bundle
from spark_llm_summarization.experiments.raw_cache import (
    RawResultCache,
    evictable,
    inventory,
)


def _original_archives(backup, receipt, remote):
    originals = {}
    for item in remote["bundles"].values():
        path = Path(item["path"])
        if (
            path.is_symlink()
            or path.resolve().parent != backup.source_directory / "bundles"
        ):
            raise ValueError("Original archive leaves the driver bundles directory")

        uploaded = next(
            name for name in receipt["files"] if Path(name).name == path.name
        )
        if receipt["files"][uploaded]["sha256"] != item["sha256"]:
            raise ValueError("Original and uploaded archive identities differ")

        originals[path.resolve().relative_to(backup.source_directory).as_posix()] = (
            uploaded
        )

    return originals


def _validators(study, campaign, run_directory, files):
    directory = study / "control/validation-cache" / campaign
    identity = read_json(directory / "last-operation.json")["validator_identity"]
    receipts = [
        read_json(path)
        for path in directory.glob("*.json")
        if path.name != "last-operation.json"
    ]
    plan = read_json(study / campaign / "plan.json")
    validators = {}
    for attempt in sorted(run_directory.glob("attempt-*")):
        status = read_json(attempt / "status.json")
        if not status.get("success") or (attempt / "exclusion.json").exists():
            continue

        relative = attempt.relative_to(study / campaign).as_posix()
        checksums = {
            name.removeprefix(attempt.name + "/"): value["sha256"]
            for name, value in files.items()
            if name.startswith(attempt.name + "/")
        }
        matching = [
            item
            for item in receipts
            if item.get("validated") is True
            and item.get("validator_identity") == identity
            and item.get("campaign_plan_sha256") == fingerprint(plan)
            and item.get("attempt") == relative
            and item.get("evidence_sha256") == fingerprint(checksums)
        ]
        if not matching:
            raise ValueError("Full frozen validation is required before raw cleanup")

        validators[relative] = identity

    if not validators:
        raise ValueError("Raw cleanup has no validated attempt")

    return validators


def _new_record(backup, receipt, originals):
    campaign, run_id = receipt["campaign"], receipt["run_id"]
    with backup._restored_checkpoint(receipt) as restored:
        proof_name = next(
            name for name in receipt["files"] if name.endswith("-verified.json")
        )
        proof = read_json(restored / proof_name)
        reports = restored / "raw-report"
        extract_bundle(restored / proof["report_archive"], reports)
        report = read_json(reports / "summary.json")
        row = next(row for row in report["runs"] if row["run_id"] == run_id)
        if row["state"] != "success":
            raise ValueError("Raw cleanup requires an accepted successful run")

        run_directory = backup.study / campaign / "attempts" / run_id
        files = inventory(run_directory)
        archive = proof["attempt_archive"]
        manifest = verify_bundle(restored / archive)
        number = receipt["attempt_number"]
        archived = {
            ("attempt-0001/" + name if number == 1 else name): value
            for name, value in manifest["files"].items()
        }
        if files != archived:
            raise ValueError("Raw files differ from the verified cloud archive")

        restore_bytes = receipt["files"][archive]["size_bytes"] + 2 * sum(
            item["size_bytes"] for item in files.values()
        )
        if restore_bytes > backup.raw_restore_max_bytes:
            raise ValueError(
                "Raw cleanup would exceed the configured restoration budget"
            )

        validators = _validators(backup.study, campaign, run_directory, files)
        successful = {Path(name).name for name in validators}
        return dict(
            format_version=1,
            campaign=campaign,
            run_id=run_id,
            plan_sha256=file_sha256(backup.study / campaign / "plan.json"),
            attempt_number=number,
            archive=archive,
            archive_file=receipt["files"][archive],
            original_archives=originals,
            inventory=files,
            evicted=[
                name
                for name in files
                if evictable(name) and Path(name).parts[0] in successful
            ],
            validators=validators,
            run_record=row,
            attempt_records=[
                item for item in report["attempts"] if item["run_id"] == run_id
            ],
        )


def _save_settings(backup, root):
    settings = root / "control/raw-cache/settings.json"
    options = dict(
        rclone_config=str(backup.rclone_config) if backup.rclone_config else None,
        max_restore_bytes=backup.raw_restore_max_bytes,
        reserve_bytes=backup.reserve_bytes,
    )
    settings.parent.mkdir(parents=True, exist_ok=True)
    history = settings.parent / "settings-history" / (fingerprint(options) + ".json")
    history.parent.mkdir(exist_ok=True)
    if not history.exists():
        write_new(history, options)

    with tempfile.TemporaryDirectory(
        prefix=".raw-settings-", dir=settings.parent
    ) as temporary:
        selected = Path(temporary) / "settings.json"
        selected.write_bytes(json_bytes(options))
        selected.replace(settings)


def compact_raw_results(backup, receipt):
    """Compact only matching server-hosted copies after verified cloud restoration."""
    backup._receipt_path(receipt)
    campaign, run_id = receipt["campaign"], receipt["run_id"]
    remote_name = next(
        name for name in receipt["files"] if name.endswith("-remote.json")
    )
    remote = read_json(backup.study / remote_name)
    originals = _original_archives(backup, receipt, remote)
    cache = RawResultCache(backup.study, campaign)
    with cache.locked():
        record = cache.record(run_id)
        if record is None:
            record = _new_record(backup, receipt, originals)

        reclaimed = {}
        for root in dict.fromkeys((backup.study, backup.source_directory)):
            _save_settings(backup, root)
            saved = root / "control/raw-receipts" / (fingerprint(receipt) + ".json")
            saved.parent.mkdir(parents=True, exist_ok=True)
            if not saved.exists():
                write_new(saved, receipt)
            elif read_json(saved) != receipt:
                raise ValueError("Saved raw restoration receipt changed")

            local = {
                **record,
                "study": str(root),
                "receipt": saved.relative_to(root).as_posix(),
                "receipt_sha256": file_sha256(saved),
            }
            target = cache if root == backup.study else RawResultCache(root, campaign)
            existing = target.record(run_id)
            if existing is not None:
                local["validators"] = existing["validators"]
            else:
                local["validators"] = _validators(
                    root, campaign, root / campaign / "attempts" / run_id,
                    record["inventory"],
                )

            reclaimed[str(root)] = target.compact(local)

        for item in remote["bundles"].values():
            original = Path(item["path"])
            if original.exists():
                if file_sha256(original) != item["sha256"]:
                    raise ValueError("Original driver archive changed; it was retained")
                original.unlink()

        return dict(raw_bytes_reclaimed=reclaimed, original_archives_removed=True)
