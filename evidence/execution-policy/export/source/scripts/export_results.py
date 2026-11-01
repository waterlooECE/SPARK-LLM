"""Export reproducible tables and figures from validated campaign evidence."""

import argparse
import json

from spark_llm_summarization.experiments.exports import export_campaign


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--campaign", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()

    try:
        result = export_campaign(args.campaign, args.output)
    except (OSError, ValueError, RuntimeError) as exc:
        parser.exit(1, f"Result export error: {exc}\n")

    print(
        json.dumps(
            dict(
                campaign_id=result["campaign_id"],
                purpose=result["purpose"],
                complete=result["complete"],
                figures=len(result["figures"]),
                output=args.output,
            ),
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
