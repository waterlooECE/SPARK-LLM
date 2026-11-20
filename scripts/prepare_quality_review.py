"""Freeze and export a blinded quality review from completed local model cohorts."""

import argparse
from pathlib import Path
import sys


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))


def main() -> None:
    from spark_llm_summarization.measurement.quality_review import (
        prepare_quality_review,
    )

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--comparison", type=Path, required=True)
    parser.add_argument("--small-study", type=Path, required=True)
    parser.add_argument("--large-study", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    try:
        result = prepare_quality_review(
            args.comparison, args.small_study, args.large_study, args.output
        )
    except (OSError, ValueError, KeyError) as error:
        parser.exit(1, f"Local quality review: {error}\n")

    print(f"Prepared {result['primary_cases']} unscored cases in {args.output}")


if __name__ == "__main__":
    main()
