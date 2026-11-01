"""Validate a stopped local campaign copy and write separate ROUGE comparisons."""

import argparse
import json

from spark_llm_summarization.measurement.summary_validation import validate_summaries


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--campaign", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument(
        "--requirements",
        help="Required-pairs JSON; exit 0 only if the preservation check passes",
    )
    parser.add_argument(
        "--compare",
        nargs=2,
        action="append",
        default=[],
        metavar=("BASELINE_RUN", "CANDIDATE_RUN"),
        help="Add a same-repetition pair from a frozen comparison; may be repeated",
    )
    args = parser.parse_args()

    try:
        report = validate_summaries(
            args.campaign, args.output, comparisons=args.compare,
            requirements=args.requirements,
        )
    except (
        OSError, ValueError, RuntimeError, KeyError, TypeError, ArithmeticError
    ) as exc:
        if args.requirements:
            print(json.dumps(dict(
                status="fail",
                structural_validation="fail",
                relative_output_preservation="not_assessed",
                factual_consistency="not_assessed",
                error=str(exc),
            )))

        parser.exit(1, f"Summary validation error: {exc}\n")

    summary = dict(
        campaign_id=report["campaign_id"],
        campaign_complete=report["campaign_complete"],
        assessed_runs=len(report["runs"]),
        comparisons=len(report["comparisons"]),
        output=args.output,
    )

    if args.requirements:
        summary["acceptance"] = {
            key: report["acceptance"][key] for key in (
                "name", "status", "structural_validation",
                "relative_output_preservation", "required_comparisons",
                "assessed_comparisons",
            )
        }

    print(json.dumps(summary, indent=2))

    if args.requirements:
        status = report["acceptance"]["status"]
        parser.exit({"pass": 0, "fail": 1, "inconclusive": 3}[status])


if __name__ == "__main__":
    main()
