"""Exercise background cloud uploads with synthetic checkpoints and no GPU or SSH."""

import argparse
from pathlib import Path
import shutil

from spark_llm_summarization.artifacts import file_sha256, json_bytes
from spark_llm_summarization.experiments.bundles import create_bundle
from spark_llm_summarization.experiments.result_backup import ResultBackup
from spark_llm_summarization.experiments.upload_queue import UploadQueue
from tests.integration.check_result_backup import SyntheticCampaign


def synthetic_checkpoint(output, study, plan, run):
    """Create only fake protocol data; these flags are not measured execution evidence."""
    source = output / "payloads" / run["run_id"]
    source.mkdir(parents=True)
    (source / "README.txt").write_text(
        "Synthetic upload protocol check, not experimental results.\n"
    )
    reports = output / "reports" / run["run_id"]
    reports.mkdir(parents=True)
    summary = reports / "summary.json"
    summary.write_bytes(json_bytes(dict(synthetic=True)))
    prefix = f"synthetic-{run['order_index'] + 1:03d}-{run['run_id']}"
    bundles = {}
    for kind, directory in (("attempt", source), ("reports", reports)):
        archive = study / "bundles" / f"{prefix}-{kind}.tar.gz"
        create_bundle(directory, archive)
        bundles[kind] = dict(path=str(archive), sha256=file_sha256(archive))

    control = study / "control"
    remote = dict(
        campaign_id=plan["campaign_id"],
        run_id=run["run_id"],
        index=run["order_index"] + 1,
        state="success",
        bundles=bundles,
        summary_sha256=file_sha256(summary),
    )
    (control / f"{prefix}-remote.json").write_bytes(json_bytes(remote))
    proof = control / f"{prefix}-verified.json"
    proof.write_bytes(
        json_bytes(
            dict(
                campaign="synthetic",
                run_id=run["run_id"],
                attempt_number=1,
                order_index=run["order_index"],
                state="success",
                bundle_verified=True,
                summary_byte_identical=True,
                summary_sha256=file_sha256(summary),
                attempt_archive=str(
                    Path(bundles["attempt"]["path"]).relative_to(study)
                ),
                report_archive=str(Path(bundles["reports"]["path"]).relative_to(study)),
            )
        )
    )
    return proof


def check_queue(output, remote, rclone_config):
    output.mkdir(parents=True, exist_ok=False)
    fixture = SyntheticCampaign()
    fixture.setUp()
    try:
        directory, plan = fixture.freeze(
            purpose="benchmark",
            name="synthetic",
            conditions=[
                dict(
                    id="synthetic",
                    manifest=str(fixture.evaluation),
                    gpu_workers=1,
                    partitions=3,
                    partition_policy="token_balanced",
                )
            ],
        )
        study = output / "synthetic-controller"
        shutil.copytree(directory, study / "synthetic")
        backup = ResultBackup(
            study,
            remote,
            experiment_number=9,
            rclone_config=rclone_config,
            cleanup_archives=True,
            background_uploads=True,
        )
        queue = UploadQueue(
            backup,
            reserve_bytes=1024**2,
            max_pending_bytes=10 * 1024**2,
            source_directory=output,
        )
        queue.start()
        try:
            queue.frozen_inputs("synthetic")
            enqueued = []
            for run in plan["order"]:
                queue.before_run()
                proof = synthetic_checkpoint(output, study, plan, run)
                saved = queue.checkpoint("synthetic", run, proof)
                enqueued.append(saved.get("queued", False))
            queue.drain()
        finally:
            queue.close()
        status = queue.status()
        if status["pending_runs"] != 0 or status["completed_runs"] != 3:
            raise AssertionError("Background queue did not verify all synthetic runs")
        if list((study / "bundles").glob("*.tar.gz")):
            raise AssertionError("Verified synthetic archive copies were not cleaned")
        report = dict(
            success=True,
            scope="synthetic_upload_protocol_only_no_gpu_or_ssh",
            queued_before_verification=enqueued,
            queue=status,
            cloud_root=f"{remote}/{study.name}",
        )
        (output / "verification.json").write_bytes(json_bytes(report))
        return report
    finally:
        fixture.doCleanups()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--remote", required=True, help="Dedicated rclone test folder")
    parser.add_argument("--rclone-config", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    print(
        json_bytes(
            check_queue(args.output.resolve(), args.remote, args.rclone_config)
        ).decode(),
        end="",
    )


if __name__ == "__main__":
    main()
