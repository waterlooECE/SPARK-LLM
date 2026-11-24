"""Analyze copied Nebula traces locally without models or server access."""

import argparse
import json
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))


def main() -> None:
    from spark_llm_summarization.measurement.nebula_trace_analysis import (
        analyze_saved_traces,
    )

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--comparison",
        type=Path,
        default=ROOT / "evidence/nebula-model-comparison/comparison.json",
    )
    parser.add_argument(
        "--protocol",
        type=Path,
        default=ROOT / "configs/experiments/nebula/model-comparison.json",
    )
    parser.add_argument("--small-study", type=Path, required=True)
    parser.add_argument("--large-study", type=Path, required=True)
    parser.add_argument("--fourteen-snapshot", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--plots", action="store_true")
    args = parser.parse_args()
    try:
        report = analyze_saved_traces(
            ROOT,
            args.comparison,
            args.protocol,
            {"1.5B": args.small_study, "7B": args.large_study},
            args.output,
            fourteen_snapshot=args.fourteen_snapshot,
        )
        if args.plots:
            os.environ.setdefault(
                "MPLCONFIGDIR", str(ROOT / "results/matplotlib-cache")
            )
            from spark_llm_summarization.measurement.nebula_trace_plots import (
                render_trace_analysis,
            )

            render_trace_analysis(report, args.output)
    except (OSError, ValueError, KeyError) as error:
        parser.exit(1, f"Local trace analysis: {error}\n")

    print(
        json.dumps(
            dict(
                state=report["state"],
                accepted_runs=report["accepted_runs"],
                unique_reports=report["unique_reports"],
                output=str(args.output),
            )
        )
    )


if __name__ == "__main__":
    main()
