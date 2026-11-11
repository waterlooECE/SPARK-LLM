"""Verify a completed local Nebula copy and retain its compact publication evidence."""

import argparse
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from spark_llm_summarization.publication.nebula import (
    CAMPAIGN_ID,
    FOLLOWUP_CAMPAIGN_ID,
    retain_nebula,
)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--study", type=Path, required=True)
    parser.add_argument("--analysis", type=Path, required=True)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--output-budget", type=int, choices=(256, 1024), default=256)
    args = parser.parse_args()
    campaign_id = FOLLOWUP_CAMPAIGN_ID if args.output_budget == 1024 else CAMPAIGN_ID
    retain_nebula(
        args.study,
        args.analysis,
        args.archive,
        args.output,
        campaign_id=campaign_id,
        output_budget=args.output_budget,
    )
    print(args.output)


if __name__ == "__main__":
    main()
