"""Review copied chunk-size results, retaining explicitly deferred comparisons."""

import argparse
from pathlib import Path

from spark_llm_summarization.experiments.chunk_size_review import analyze_chunk_sizes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--analysis-root", type=Path, required=True)
    parser.add_argument("--deferrals", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    data = analyze_chunk_sizes(args.analysis_root, args.deferrals, args.output)
    print(f"Reviewed {len(data['observations'])} accepted runs: {args.output}")


if __name__ == "__main__":
    main()
