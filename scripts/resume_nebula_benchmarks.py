"""Resume the reviewed Nebula sequence without repeating completed inference."""

import argparse
from pathlib import Path

from spark_llm_summarization.experiments.nebula_benchmark_recovery import run_recovery


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", type=Path, required=True)
    parser.add_argument("--check-only", action="store_true")
    args = parser.parse_args()
    run_recovery(args.plan, check_only=args.check_only)


if __name__ == "__main__":
    main()
