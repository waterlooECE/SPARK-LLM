"""Continue all frozen study stages with a verified local checkpoint after each run."""

import argparse
import json
import math
import sys
from pathlib import Path

from spark_llm_summarization.experiments.controller_launch import launch_controller
from spark_llm_summarization.experiments.study import (
    StudySSH,
    frozen_report,
    run_study,
    stage_sequence,
)
from spark_llm_summarization.experiments.study_remote import (
    deferred_runs,
    read_deferrals,
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--local-study", type=Path, required=True)
    parser.add_argument("--remote-study", required=True)
    parser.add_argument("--server", required=True)
    parser.add_argument("--remote-python", required=True)
    parser.add_argument("--ssh-key")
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

    transport = StudySSH(
        args.server, args.remote_study, args.remote_python, args.ssh_key
    )
    run_study(
        study,
        transport,
        campaigns=args.campaigns,
        retry_runs=args.retry_run,
        deferrals=args.deferrals,
        max_hours=args.max_hours,
    )


if __name__ == "__main__":
    raise SystemExit(main())
