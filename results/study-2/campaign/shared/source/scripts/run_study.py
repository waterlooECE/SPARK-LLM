"""Continue all frozen study stages with a verified local checkpoint after each run."""

import argparse
import json
import math
import sys
from pathlib import Path

from spark_llm_summarization.experiments.controller_launch import launch_controller
from spark_llm_summarization.experiments.result_backup import ResultBackup
from spark_llm_summarization.experiments.study import (
    StudySSH,
    frozen_report,
    run_study,
    seed_local_campaigns,
    stage_sequence,
)
from spark_llm_summarization.experiments.study_remote import (
    deferred_runs,
    read_deferrals,
)
from spark_llm_summarization.experiments.upload_queue import UploadQueue


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--local-study", type=Path, required=True)
    parser.add_argument("--remote-study", required=True)
    parser.add_argument("--server", required=True)
    parser.add_argument("--remote-python", required=True)
    parser.add_argument("--ssh-key")
    parser.add_argument(
        "--execution-backend",
        choices=("spark_standalone", "gpu_submit"),
        default="spark_standalone",
    )
    parser.add_argument(
        "--on-server",
        action="store_true",
        help="Run on the Spark driver host, without SSH to the driver itself",
    )
    parser.add_argument(
        "--backup-remote",
        help="Authorized rclone destination for verified result backups",
    )
    parser.add_argument(
        "--rclone-config", type=Path,
        help="Private rclone configuration path; its contents are never captured",
    )
    parser.add_argument(
        "--cleanup-archives", action="store_true",
        help="Remove restored-and-verified controller archive copies after upload; keep raw results",
    )
    parser.add_argument("--upload-mode", choices=("sync", "background"), default="sync")
    parser.add_argument("--upload-reserve-gib", type=float, default=2)
    parser.add_argument("--upload-max-pending-gib", type=float, default=1)
    parser.add_argument("--cleanup-raw", action="store_true")
    parser.add_argument("--raw-restore-max-gib", type=float, default=4)
    parser.add_argument(
        "--experiment-number", type=int,
        help="Explicit study number for a standalone campaign's uploaded run map",
    )
    parser.add_argument(
        "--max-hours",
        type=float,
        help="Stop starting new matched policy blocks after this many hours; finish and collect the active block",
    )
    parser.add_argument(
        "--deferrals", type=Path, help="Reviewed unavailable conditions and evidence"
    )
    parser.add_argument(
        "--retry-run",
        action="append",
        default=[],
        metavar="RUN_ID",
        help="Explicitly retry a reviewed incomplete run; repeat for additional runs",
    )
    parser.add_argument(
        "--campaigns",
        nargs="+",
        default=["principal", "natural"],
        help="Frozen campaign directory names, in execution order",
    )
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--preview", action="store_true")
    modes.add_argument("--background", action="store_true")
    modes.add_argument("--foreground", action="store_true")
    args = parser.parse_args()
    if args.max_hours is not None and (
        not math.isfinite(args.max_hours) or args.max_hours <= 0
    ):
        parser.error("--max-hours must be a positive finite number")

    study = args.local_study.resolve()
    if args.cleanup_archives and not args.backup_remote:
        parser.error("--cleanup-archives requires --backup-remote")

    if args.cleanup_raw and (not args.backup_remote or not args.on_server):
        parser.error("--cleanup-raw requires --backup-remote and --on-server")

    if args.upload_mode == "background" and (
        not args.backup_remote or not args.on_server
    ):
        parser.error("Background uploads require --backup-remote and --on-server")

    if any(
        not math.isfinite(value) or value <= 0
        for value in (
            args.upload_reserve_gib, args.upload_max_pending_gib, args.raw_restore_max_gib
        )
    ):
        parser.error("Upload disk budgets must be positive finite GiB values")

    if args.experiment_number is not None and (
        args.experiment_number < 1 or len(args.campaigns) != 1
    ):
        parser.error("--experiment-number needs a positive integer and one campaign")

    if args.preview:
        stages = []
        reports = {}
        review = read_deferrals(args.deferrals) if args.deferrals else None
        matched_review = False
        for selected in stage_sequence(study, args.campaigns):
            campaign = selected["campaign"]
            if campaign not in reports:
                reports[campaign] = frozen_report(study, campaign)["report"]

            states = {run["run_id"]: run["state"] for run in reports[campaign]["runs"]}
            deferred = set()
            if review and review["campaign_id"] == selected["campaign_id"]:
                plan = json.loads((study / campaign / "plan.json").read_text())
                deferred = deferred_runs(plan, reports[campaign], review)
                matched_review = True

            selected_ids = {run["run_id"] for run in selected["runs"]}
            stages.append(
                dict(
                    campaign=campaign,
                    stage=selected["stage"] or campaign,
                    target=len(selected["runs"]),
                    deferred_run_ids=sorted(deferred & selected_ids),
                    pending_selected=sum(
                        states[identifier] == "pending" and identifier not in deferred
                        for identifier in selected_ids
                    ),
                    states={
                        state: sum(
                            states[run["run_id"]] == state for run in selected["runs"]
                        )
                        for state in sorted(set(states.values()))
                    },
                )
            )
            if "run_reuse" in reports[campaign]:
                stages[-1]["run_reuse"] = reports[campaign]["run_reuse"]
                stages[-1]["experiments"] = [
                    {
                        key: experiment[key]
                        for key in (
                            "number", "id", "title", "planned_runs", "completed_runs"
                        )
                    }
                    for experiment in reports[campaign]["experiments"]
                ]
        if review and not matched_review:
            parser.error("Deferral review does not match a selected campaign")

        print(json.dumps(stages, indent=2))
        return

    if args.background or args.foreground:
        return launch_controller(
            study,
            Path(__file__),
            sys.argv[1:],
            background=args.background,
        )

    if args.on_server:
        remote = Path(args.remote_study).resolve()
        if study.is_relative_to(remote) or remote.is_relative_to(study):
            parser.error(
                "Controller checkpoints and driver results need separate directories"
            )

        study.mkdir(parents=True, exist_ok=True)
        seed_local_campaigns(study, remote)

    transport = StudySSH(
        args.server,
        args.remote_study,
        args.remote_python,
        args.ssh_key,
        on_server=args.on_server,
        execution_backend=args.execution_backend,
    )
    backup = None
    if args.backup_remote:
        backup = ResultBackup(
            study, args.backup_remote,
            experiment_number=args.experiment_number,
            rclone_config=args.rclone_config,
            cleanup_archives=args.cleanup_archives or args.cleanup_raw,
            background_uploads=args.upload_mode == "background",
            cleanup_raw=args.cleanup_raw,
            source_directory=Path(args.remote_study) if args.on_server else None,
            raw_restore_max_bytes=int(args.raw_restore_max_gib * 1024**3),
            reserve_bytes=int(args.upload_reserve_gib * 1024**3),
        )
        if args.upload_mode == "background":
            backup = UploadQueue(
                backup,
                reserve_bytes=int(args.upload_reserve_gib * 1024**3),
                max_pending_bytes=int(args.upload_max_pending_gib * 1024**3),
                source_directory=Path(args.remote_study),
            )
    run_study(
        study,
        transport,
        campaigns=args.campaigns,
        retry_runs=args.retry_run,
        deferrals=args.deferrals,
        max_hours=args.max_hours,
        backup=backup,
    )


if __name__ == "__main__":
    raise SystemExit(main())
