"""Check real cloud uploads using synthetic bundles, without SSH or GPU work."""

import argparse
import csv
from pathlib import Path
import shutil
import unittest

from spark_llm_summarization.artifacts import file_sha256, json_bytes
from spark_llm_summarization.experiments.bundles import create_bundle, verify_bundle
from spark_llm_summarization.experiments.result_backup import BackupError, ResultBackup
from tests.fixtures.campaigns import CampaignFixture


class SyntheticCampaign(CampaignFixture, unittest.TestCase):
    """Prepare fake input records only; no model, dataset or executor is used."""


def check_backup(output: Path, remote: str, rclone_config: Path | None) -> dict:
    output.mkdir(parents=True, exist_ok=False)
    fixture = SyntheticCampaign()
    fixture.setUp()
    try:
        directory, plan = fixture.freeze(
            purpose="benchmark",
            name="synthetic",
            conditions=[
                dict(
                    id="synthetic-control",
                    manifest=str(fixture.evaluation),
                    gpu_workers=1,
                    partitions=3,
                    partition_policy="token_balanced",
                )
            ],
        )
        study = output / "synthetic-study"
        shutil.copytree(directory, study / "synthetic")
        backup = ResultBackup(
            study,
            remote,
            experiment_number=9,
            rclone_config=rclone_config,
        )
        frozen = backup.frozen_inputs("synthetic")
        mapping = backup.mappings["synthetic"]

        source = output / "synthetic-payload"
        source.mkdir()
        (source / "README.txt").write_text(
            "Synthetic cloud upload check. No experiment measurements.\n"
        )
        archive = study / "bundles/synthetic.tar.gz"
        create_bundle(source, archive)
        paths = [archive, Path(str(archive) + ".sha256")]
        original = archive.read_bytes()
        original_transfer = backup._rclone

        def interrupt_after_copy(*arguments):
            original_transfer(*arguments)
            if arguments[0] == "copy":
                raise BackupError("Simulated interruption after payload upload")

        suffix = f"{plan['campaign_id']}/synthetic-check"
        metadata = dict(
            kind="run_checkpoint",
            campaign_id=plan["campaign_id"],
            run_id=plan["order"][0]["run_id"],
            attempt_number=1,
            state="success",
        )
        backup._rclone = interrupt_after_copy
        try:
            backup._publish(suffix, paths, **metadata)
        except BackupError as error:
            if "Simulated interruption" not in str(error):
                raise
        else:
            raise AssertionError("Interruption was not exercised")
        finally:
            backup._rclone = original_transfer

        receipt = backup._publish(suffix, paths, **metadata)
        reused = backup._publish(suffix, paths, **metadata)
        if reused != receipt:
            raise AssertionError("The verified receipt was not reused")

        restored = output / "restored"
        backup._rclone("copy", receipt["destination"], str(restored), "--immutable")
        restored_archive = restored / archive.relative_to(study)
        verify_bundle(restored_archive)
        if restored_archive.read_bytes() != original:
            raise AssertionError("Restored archive bytes changed")

        unrelated = output / "unrelated-objects"
        unrelated.mkdir()
        (unrelated / "unrelated.txt").write_text("Not part of the saved receipt.\n")
        backup._rclone("copy", str(unrelated), receipt["destination"], "--immutable")
        with backup._restored_checkpoint(receipt) as selected:
            if (selected / "unrelated.txt").exists():
                raise AssertionError("Restoration copied an unlisted cloud object")

        cleanup = backup.cleanup_checkpoint_archives(receipt)
        if archive.exists() or cleanup["bytes_reclaimed"] != len(original):
            raise AssertionError("Verified archive cache was not reclaimed")
        if not (source / "README.txt").is_file() or not paths[1].is_file():
            raise AssertionError("Cleanup removed raw data or its checksum")

        backup.restore_archive(archive)
        if archive.read_bytes() != original:
            raise AssertionError("Evicted archive was not restored byte-for-byte")

        index = output / "restored-index"
        backup._rclone("copy", mapping["destination"], str(index), "--immutable")
        expected = mapping["files"]["experiment-runs.csv"]["sha256"]
        if (
            file_sha256(index / "experiment-runs.csv") != expected
            or (index / "experiment-runs.csv.sha256").read_text().strip() != expected
        ):
            raise AssertionError("Downloaded mapping checksum differs")

        with (index / "experiment-runs.csv").open() as stream:
            rows = list(csv.DictReader(stream))
        if {row["run_id"] for row in rows} != {run["run_id"] for run in plan["order"]}:
            raise AssertionError("Downloaded run map differs from the frozen plan")
        if {row["experiment_number"] for row in rows} != {"9"}:
            raise AssertionError("Explicit standalone study number was lost")

        report = dict(
            success=True,
            scope="synthetic_cpu_only_no_ssh_or_gpu",
            interrupted_upload_resumed=True,
            receipt_reused=True,
            restored_archive_byte_identical=True,
            mapping_rows=len(rows),
            cleanup_bytes_reclaimed=cleanup["bytes_reclaimed"],
            evicted_archive_restored_byte_identical=True,
            restoration_excludes_unlisted_objects=True,
            frozen_destination=frozen["destination"],
            mapping_destination=mapping["destination"],
            archive_destination=receipt["destination"],
        )
        (output / "verification.json").write_bytes(json_bytes(report))
        return report
    finally:
        fixture.doCleanups()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--remote", required=True, help="Dedicated rclone test folder")
    parser.add_argument("--rclone-config", type=Path)
    parser.add_argument(
        "--output", type=Path, required=True, help="New local directory"
    )
    args = parser.parse_args()
    report = check_backup(args.output.resolve(), args.remote, args.rclone_config)
    print(json_bytes(report).decode(), end="")


if __name__ == "__main__":
    main()
