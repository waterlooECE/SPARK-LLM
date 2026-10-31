"""Split calibration inputs, freeze a cost proxy, and screen held-out evidence."""

import argparse
from pathlib import Path

from spark_llm_summarization.artifacts import read_json, write_new
from spark_llm_summarization.experiments.compute_cost import (
    fit_cost_model,
    screen_cost_model,
    split_calibration,
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    split = commands.add_parser(
        "split", help="Freeze disjoint calibration subsets before measuring"
    )
    split.add_argument("--manifest", type=Path, required=True)
    split.add_argument("--fit-documents", type=int, required=True)
    split.add_argument("--seed", type=int, default=42)
    split.add_argument("--output", type=Path, required=True)
    fit = commands.add_parser(
        "fit", help="Fit stage costs and a token baseline from scalar calibration"
    )
    fit.add_argument("--runs", type=Path, nargs="+", required=True)
    fit.add_argument("--output", type=Path, required=True)
    screen = commands.add_parser(
        "screen", help="Check held-out prediction and source-only candidate layouts"
    )
    screen.add_argument("--model", type=Path, required=True)
    screen.add_argument("--validation-runs", type=Path, nargs="+", required=True)
    screen.add_argument("--targets", type=Path, nargs="+", required=True)
    screen.add_argument("--partitions", type=int, required=True)
    screen.add_argument("--seed", type=int, default=42)
    screen.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    if args.output.exists():
        parser.error("Output must be new")

    if args.command == "split":
        subsets = split_calibration(
            read_json(args.manifest), fit_documents=args.fit_documents, seed=args.seed
        )
        args.output.mkdir(parents=True, exist_ok=False)
        for role, manifest in subsets.items():
            write_new(args.output / f"{role}.json", manifest)

        print("COMPUTE_COST_SPLIT_OK")
    elif args.command == "fit":
        write_new(args.output, fit_cost_model(args.runs))
        print("COMPUTE_COST_FIT_OK")
    else:
        report = screen_cost_model(
            read_json(args.model),
            args.validation_runs,
            [read_json(path) for path in args.targets],
            partition_count=args.partitions,
            seed=args.seed,
        )
        write_new(args.output, report)
        print(
            f"COMPUTE_COST_SCREEN_OK held_out_mae_improves={report['held_out_mae_improves']}"
        )


if __name__ == "__main__":
    main()
