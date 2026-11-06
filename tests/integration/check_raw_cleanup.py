"""Check real cloud cleanup and process restart using only synthetic CPU results."""

import argparse
from collections import Counter
from contextlib import redirect_stdout
import csv
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

from spark_llm_summarization.artifacts import file_sha256, json_bytes, read_json
from spark_llm_summarization.experiments.raw_cache import RawResultCache, inventory
from spark_llm_summarization.experiments.result_backup import BackupError, ResultBackup
from spark_llm_summarization.experiments.study import frozen_report, run_study
from spark_llm_summarization.experiments.upload_queue import UploadQueue
from spark_llm_summarization.experiments.workflows import analyze
from tests.fixtures.campaigns import ROOT
from tests.integration.check_result_backup import SyntheticCampaign
from tests.unit.test_raw_cleanup import RawTransport


CAMPAIGN = "synthetic"
STOP_MARKER = "Synthetic stop after verified raw cleanup"


def backup_for(output, remote, rclone_config):
    return ResultBackup(
        output / "synthetic-controller",
        remote,
        experiment_number=99,
        rclone_config=rclone_config,
        cleanup_raw=True,
        background_uploads=True,
        source_directory=output / "synthetic-driver",
        reserve_bytes=1024**2,
        raw_restore_max_bytes=64 * 1024**2,
    )


def ledger(output):
    path = output / "synthetic-executions.jsonl"
    return (
        [json.loads(line) for line in path.read_text().splitlines()]
        if path.exists()
        else []
    )


def controller_phase(output, remote, rclone_config, *, stop_after_cleanup):
    """Use the real controller/uploader with a CPU fixture as its only executor."""
    fixture = SyntheticCampaign()
    fixture.setUp()
    try:

        def execute(command, **options):
            attempt = Path(command[command.index("--output") + 1]).parent
            with (output / "synthetic-executions.jsonl").open("ab") as stream:
                stream.write(
                    (
                        json.dumps(
                            dict(run_id=attempt.parent.name, attempt=attempt.name)
                        )
                        + "\n"
                    ).encode()
                )
            return fixture.successful_executor(command, **options)

        driver, study = output / "synthetic-driver", output / "synthetic-controller"
        transport = RawTransport(driver, execute)
        backup = backup_for(output, remote, rclone_config)
        finish = backup._finish_checkpoint

        def stop_after_verified_cleanup(receipt):
            finish(receipt)
            raise BackupError(STOP_MARKER)

        if stop_after_cleanup:
            backup._finish_checkpoint = stop_after_verified_cleanup

        queue = UploadQueue(
            backup,
            reserve_bytes=1024**2,
            max_pending_bytes=1,
            source_directory=driver,
        )
        stopped = False
        try:
            run_study(study, transport, campaigns=(CAMPAIGN,), backup=queue)
        except BackupError as error:
            if not stop_after_cleanup or STOP_MARKER not in str(error):
                raise
            stopped = True

        if stopped is not stop_after_cleanup:
            raise AssertionError("The controlled stop was not exercised")

        report = dict(
            pid=os.getpid(),
            controlled_stop=stopped,
            queue=queue.status(),
            executions=ledger(output),
        )
        name = "stopped" if stopped else "resumed"
        (output / f"{name}.json").write_bytes(json_bytes(report))
    finally:
        fixture.doCleanups()


def assert_evicted(output):
    """Check both local copies without treating a missing recovery record as valid."""
    records = 0
    for name in ("synthetic-controller", "synthetic-driver"):
        root = output / name
        if list((root / "bundles").glob("*.tar.gz")):
            raise AssertionError("Covered synthetic gzip archives were retained")
        cache = RawResultCache(root, CAMPAIGN)
        for path in cache.directory.glob("*.json"):
            record = cache.record(path.stem)
            directory = cache.campaign / "attempts" / record["run_id"]
            if not record["evicted"] or any(
                (directory / item).exists() for item in record["evicted"]
            ):
                raise AssertionError("Covered synthetic raw files were not evicted")
            records += 1
    return records


def audit_phase(output, remote, rclone_config):
    """Restore original evidence through the normal audit and analysis entry points."""
    study = output / "synthetic-controller"
    saved = read_json(study / CAMPAIGN / "reports/summary.json")
    before = ledger(output)
    if frozen_report(study, CAMPAIGN, full_audit=True)["report"] != saved:
        raise AssertionError("Full audit changed the synthetic campaign summary")

    cache = RawResultCache(study, CAMPAIGN)
    run_id = saved["runs"][0]["run_id"]
    record = cache.record(run_id)
    with cache.materialize_run(run_id):
        if inventory(cache.campaign / "attempts" / run_id) != record["inventory"]:
            raise AssertionError("Restored raw evidence differs byte-for-byte")

    with redirect_stdout(io.StringIO()):
        exit_code = analyze(ROOT, {CAMPAIGN: study / CAMPAIGN}, output / "analysis")
    exported = read_json(
        output / "analysis" / f"{CAMPAIGN}-export/campaign-summary.json"
    )
    if exit_code != 0 or exported != saved:
        raise AssertionError("Analysis did not reproduce the saved synthetic summary")

    driver_cache = RawResultCache(output / "synthetic-driver", CAMPAIGN)
    driver_record = driver_cache.record(run_id)
    name = next(iter(driver_record["original_archives"]))
    archive = driver_cache.study / name
    if not driver_cache.restore_original_archive(archive):
        raise AssertionError("Original driver archive has no recovery record")
    if file_sha256(archive) != Path(str(archive) + ".sha256").read_text().strip():
        raise AssertionError("Original driver archive was not restored byte-for-byte")
    backup = backup_for(output, remote, rclone_config)
    backup.compact_raw_results(read_json(driver_cache.study / driver_record["receipt"]))

    if ledger(output) != before:
        raise AssertionError("Audit or analysis repeated synthetic execution")
    if assert_evicted(output) != 6:
        raise AssertionError("Restoration did not release its temporary evidence")
    (output / "audited.json").write_bytes(
        json_bytes(
            dict(
                pid=os.getpid(),
                full_audit_matches=True,
                analysis_matches=True,
                raw_bytes_match=True,
                driver_archive_bytes_match=True,
                restored_files_released=True,
            )
        )
    )


def check_raw_cleanup(output, remote, rclone_config):
    if "_upload-tests" not in Path(remote.partition(":")[2]).parts:
        raise ValueError("Use a dedicated _upload-tests cloud folder")

    output.mkdir(parents=True, exist_ok=False)
    (output / "README.txt").write_text(
        "Synthetic CPU protocol check only. No GPU, SSH or scientific measurements.\n"
    )
    fixture = SyntheticCampaign()
    fixture.setUp()
    try:
        directory, plan = fixture.freeze(
            name=CAMPAIGN,
            purpose="benchmark",
            conditions=[
                dict(
                    id="synthetic",
                    manifest=str(fixture.evaluation),
                    gpu_workers=1,
                    partitions=3,
                    partition_policy="equal_count",
                )
            ],
        )
        for name in ("synthetic-controller", "synthetic-driver"):
            shutil.copytree(directory, output / name / CAMPAIGN)
    finally:
        fixture.doCleanups()

    environment = dict(
        os.environ,
        PYTHONPATH=os.pathsep.join((str(ROOT / "src"), str(ROOT))),
        PYTHONDONTWRITEBYTECODE="1",
    )
    for phase in ("stop", "resume", "audit"):
        print("SYNTHETIC_PHASE", phase, flush=True)
        command = [
            sys.executable,
            str(Path(__file__).resolve()),
            "--output",
            str(output),
            "--remote",
            remote,
            "--phase",
            phase,
        ]
        if rclone_config:
            command.extend(["--rclone-config", str(rclone_config)])
        with (output / f"{phase}.log").open("x") as stream:
            subprocess.run(
                command,
                env=environment,
                check=True,
                stdout=stream,
                stderr=subprocess.STDOUT,
            )
        if phase == "stop" and (
            len(ledger(output)) != 1 or assert_evicted(output) != 2
        ):
            raise AssertionError(
                "The first process did not stop after one verified cleanup"
            )

    expected = {run["run_id"]: 1 for run in plan["order"]}
    counts = dict(Counter(row["run_id"] for row in ledger(output)))
    stopped, resumed, audited = (
        read_json(output / name)
        for name in ("stopped.json", "resumed.json", "audited.json")
    )
    if counts != expected or stopped["pid"] == resumed["pid"]:
        raise AssertionError("Restart repeated or skipped a planned synthetic run")
    if resumed["queue"]["pending_runs"] != 0 or resumed["queue"]["completed_runs"] != 3:
        raise AssertionError("Restart did not verify the pending cloud checkpoint")

    mapping = next(
        (output / "synthetic-controller/control/backups" / plan["campaign_id"]).glob(
            "index/*/experiment-runs.csv"
        )
    )
    with mapping.open() as stream:
        rows = list(csv.DictReader(stream))
    if {row["run_id"] for row in rows} != set(expected):
        raise AssertionError("Synthetic run mapping does not cover the frozen plan")

    report = dict(
        success=True,
        scope="synthetic_cpu_only_real_rclone_no_ssh_or_gpu",
        campaign_id=plan["campaign_id"],
        cloud_root=f"{remote}/synthetic-controller",
        executions_per_run=counts,
        controller_processes=[stopped["pid"], resumed["pid"]],
        restarted_pending_backup=True,
        final_queue=resumed["queue"],
        mapping_rows=len(rows),
        recovery_checks=audited,
    )
    (output / "verification.json").write_bytes(json_bytes(report))
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--remote", required=True)
    parser.add_argument("--rclone-config", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--phase", choices=("stop", "resume", "audit"), help=argparse.SUPPRESS
    )
    args = parser.parse_args()
    output = args.output.resolve()
    if args.phase == "audit":
        audit_phase(output, args.remote, args.rclone_config)
    elif args.phase:
        controller_phase(
            output,
            args.remote,
            args.rclone_config,
            stop_after_cleanup=args.phase == "stop",
        )
    else:
        print(
            json_bytes(
                check_raw_cleanup(output, args.remote, args.rclone_config)
            ).decode(),
            end="",
        )


if __name__ == "__main__":
    main()
