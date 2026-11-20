"""Prepare or compare completed local 1.5B/7B cohorts without contacting servers."""

import argparse
import json
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))


def main() -> None:
    from spark_llm_summarization.measurement.nebula_comparison import prepare_comparison

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--protocol",
        type=Path,
        default=ROOT / "configs/experiments/nebula/model-comparison.json",
    )
    parser.add_argument("--small-study", type=Path, required=True)
    parser.add_argument("--small-analysis", type=Path, required=True)
    parser.add_argument("--large-study", type=Path, required=True)
    parser.add_argument("--large-analysis", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--plots", action="store_true")
    args = parser.parse_args()
    try:
        report = prepare_comparison(
            ROOT,
            args.protocol,
            args.small_study,
            args.small_analysis,
            args.large_study,
            args.output,
            large_analysis=args.large_analysis,
        )
        if args.plots:
            os.environ.setdefault(
                "MPLCONFIGDIR", str(ROOT / "results/matplotlib-cache")
            )
            from spark_llm_summarization.measurement.nebula_comparison_plots import (
                render_comparison,
            )

            render_comparison(report, args.output)
    except (OSError, ValueError, KeyError) as error:
        parser.exit(1, f"Local model comparison: {error}\n")

    print(
        json.dumps(
            dict(
                state=report["state"],
                measured_models=report["measured_models"],
                accepted_timings=report["accepted_timings"],
                output=str(args.output),
            )
        )
    )


if __name__ == "__main__":
    main()
