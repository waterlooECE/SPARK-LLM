"""Regenerate metrics and ROUGE-L, or export a mixed blinded manual-review sample."""

import argparse
from pathlib import Path

from spark_llm_summarization.measurement.metrics import analyze_failure, analyze_run
from spark_llm_summarization.measurement.quality import evaluate_run, export_review


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", type=Path, nargs="+")
    parser.add_argument("--review-output", type=Path)
    args = parser.parse_args()
    for run in args.runs:
        if (run / "accepted.json").exists():
            analyze_run(run)
            evaluate_run(run)
        else:
            analyze_failure(run)

    if args.review_output:
        export_review(args.runs, args.review_output)


if __name__ == "__main__":
    main()
