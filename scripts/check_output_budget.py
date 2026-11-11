"""Prepare, run, collect or compare the Nebula output-budget calibration screens."""

import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from spark_llm_summarization.experiments.output_budget import (
    collect_output_budget,
    prepare_output_budget,
    run_output_budget,
)
from spark_llm_summarization.experiments.output_budget_analysis import (
    compare_output_budgets,
)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    prepare = commands.add_parser("prepare")
    prepare.add_argument(
        "--recipe",
        type=Path,
        default=Path("configs/experiments/nebula/output-budget.json"),
    )
    prepare.add_argument("--output", type=Path, required=True)

    run = commands.add_parser("run")
    run.add_argument("--study", type=Path, required=True)

    comparison = commands.add_parser("compare")
    comparison.add_argument("--studies", type=Path, nargs="+", required=True)
    comparison.add_argument("--output", type=Path, required=True)

    collection = commands.add_parser("collect")
    collection.add_argument("--server", default="course-group6")
    collection.add_argument("--remote-study", required=True)
    collection.add_argument("--output", type=Path, required=True)
    collection.add_argument("--watch", action="store_true")
    collection.add_argument("--ssh-key", type=Path)
    args = parser.parse_args()

    if args.command == "prepare":
        report = prepare_output_budget(args.recipe, args.output)
        print(
            json.dumps(
                dict(
                    output=str(args.output),
                    groups=len(report["groups"]),
                    pilots=report["expected_pilots"],
                )
            )
        )
    elif args.command == "run":
        run_output_budget(args.study)
    elif args.command == "compare":
        report = compare_output_budgets(args.studies, args.output)
        print(json.dumps(dict(
            output=str(args.output), pilots=len(report["observations"])
        )))
    else:
        collect_output_budget(
            args.server,
            args.remote_study,
            args.output,
            args.watch,
            ssh_key=args.ssh_key,
        )


if __name__ == "__main__":
    main()
