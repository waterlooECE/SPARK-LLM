"""Freeze, execute/resume, and summarize reproducible native Spark experiment runs."""

import argparse
import json
from pathlib import Path

from spark_llm_summarization.experiments.analysis import report_campaign
from spark_llm_summarization.experiments.runner import (
    exclude_attempt,
    freeze_campaign,
    load_campaign,
    run_campaign,
    run_command,
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    freeze = sub.add_parser(
        "freeze",
        help="Save validated inputs, source and paired randomized order; no GPU work",
    )
    freeze.add_argument("--spec", type=Path, required=True)
    freeze.add_argument("--output", type=Path, required=True)

    for command in ("run", "report", "commands", "exclude"):
        child = sub.add_parser(command)
        child.add_argument("campaign", type=Path)

        if command == "run":
            child.add_argument(
                "--execution-backend",
                choices=("spark_standalone", "gpu_submit"),
                default="spark_standalone",
            )
            child.add_argument("--retry-incomplete", action="store_true")
            child.add_argument("--run-id", help="One run in a reviewed continuation")
            child.add_argument(
                "--deferrals", type=Path, help="Checksum-bound deferral review"
            )
            child.add_argument(
                "--through-stage",
                help="Run only through this stage of the frozen order",
            )
            child.add_argument(
                "--max-runs",
                type=int,
                help="Bound this invocation without changing the frozen order",
            )
        elif command == "exclude":
            child.add_argument("--run-id", required=True)
            child.add_argument("--attempt", type=int, required=True)
            child.add_argument("--rule", required=True)
            child.add_argument("--reason", required=True)

    args = parser.parse_args()

    if args.command == "freeze":
        plan = freeze_campaign(args.spec, args.output)
        print(
            json.dumps(
                dict(
                    campaign_id=plan["campaign_id"],
                    conditions=len(plan["conditions"]),
                    runs=len(plan["order"]),
                )
            )
        )

        return

    if args.command == "commands":
        plan = load_campaign(args.campaign)
        print(
            json.dumps(
                [
                    dict(
                        run=run,
                        argv=run_command(
                            args.campaign,
                            plan,
                            run,
                            args.campaign / "attempts" / run["run_id"] / "attempt-0001",
                        ),
                    )
                    for run in plan["order"]
                ],
                indent=2,
            )
        )

        return

    if args.command == "run":
        if args.max_runs is not None and args.max_runs < 1:
            parser.error("--max-runs must be positive")

        try:
            executor = None
            if args.execution_backend == "gpu_submit":
                from spark_llm_summarization.experiments.gpu_queue import (
                    queued_executor,
                    require_clean_attempts,
                )
                from spark_llm_summarization.experiments.nebula_admission import (
                    require_admission,
                )

                require_admission(args.campaign.resolve().parent)
                require_clean_attempts(args.campaign)
                executor = queued_executor

            run_campaign(
                args.campaign,
                executor=executor,
                retry_incomplete=args.retry_incomplete,
                max_runs=args.max_runs,
                through_stage=args.through_stage,
                run_id=args.run_id,
                deferrals=args.deferrals,
            )
        except (ValueError, RuntimeError) as exc:
            parser.exit(1, f"Campaign run stopped: {exc}\n")
    elif args.command == "exclude":
        exclude_attempt(
            args.campaign, args.run_id, args.attempt, rule=args.rule, reason=args.reason
        )

    report = report_campaign(args.campaign)
    print(
        json.dumps(
            dict(
                complete=report["complete"],
                runs=report["run_states"],
                attempts=report["attempt_states"],
            )
        )
    )

    if args.command == "run":
        unsuccessful = any(
            report["run_states"].get(state, 0)
            for state in ("failed", "interrupted", "unfinished", "invalid")
        )
        if args.run_id:
            selected = next(
                run for run in report["runs"] if run["run_id"] == args.run_id
            )
            unsuccessful = selected["state"] != "success"

        if unsuccessful:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
