"""Review copied input-shape calibration or benchmark evidence without model loading."""

import argparse
from pathlib import Path

from spark_llm_summarization.experiments.input_volume_review import (
    analyze_input_volume,
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--analysis-root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--purpose", choices=("calibration", "benchmark"), default="calibration"
    )
    args = parser.parse_args()
    data = analyze_input_volume(args.analysis_root, args.output, purpose=args.purpose)
    print(f"Reviewed {data['accepted_runs']} {args.purpose} runs: {args.output}")


if __name__ == "__main__":
    main()
