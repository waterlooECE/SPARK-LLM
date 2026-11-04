"""Write paired ROUGE intervals separately from validated campaign evidence."""

import argparse
import json
from pathlib import Path

from spark_llm_summarization.measurement.rouge_uncertainty import (
    bootstrap_summary_quality,
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--campaign", type=Path, required=True)
    parser.add_argument("--quality", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--resamples", type=int, default=10000)
    parser.add_argument("--seed", type=int, default=852503)
    args = parser.parse_args()

    try:
        result = bootstrap_summary_quality(
            args.campaign,
            args.quality,
            args.output,
            resamples=args.resamples,
            seed=args.seed,
        )
    except (OSError, ValueError, KeyError, TypeError, ArithmeticError) as error:
        parser.exit(1, f"ROUGE uncertainty error: {error}\n")

    print(
        json.dumps(
            dict(
                campaign_id=result["campaign_id"],
                campaign_complete=result["campaign_complete"],
                comparison_groups=len(result["comparisons"]),
                output=str(args.output),
            ),
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
