"""Review copied, completed A/B/C results without model loading or GPU work."""

import argparse
from pathlib import Path

from spark_llm_summarization.experiments.compute_review import analyze_compute_policy


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--analysis-root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    data = analyze_compute_policy(args.analysis_root, args.output)
    print(f"Reviewed {data['accepted_runs']} A/B/C runs: {args.output}")


if __name__ == "__main__":
    main()
