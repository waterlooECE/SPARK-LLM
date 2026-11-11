"""Wait for audited Nebula cohorts, then run a separately frozen calibration screen."""

import argparse
from pathlib import Path

from spark_llm_summarization.experiments.nebula_followup import run_followup


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", type=Path, required=True)
    args = parser.parse_args()
    run_followup(args.plan)


if __name__ == "__main__":
    main()
