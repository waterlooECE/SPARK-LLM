"""Screen accepted saved summaries locally without rerunning inference."""

import argparse
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from spark_llm_summarization.measurement.summary_endings import screen_campaign_endings


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--campaign", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    report = screen_campaign_endings(args.campaign, args.output)
    print(
        f"Screened {report['screened_condition_document_pairs']} outputs: {args.output}"
    )


if __name__ == "__main__":
    main()
