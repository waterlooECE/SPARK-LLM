"""Join completed principal and natural campaign evidence for offline interpretation."""

import argparse
from pathlib import Path

from spark_llm_summarization.experiments.study_diagnostics import analyze_study


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--analysis-root", required=True, type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    output = args.output or args.analysis_root / "diagnostics"
    data = analyze_study(args.analysis_root, output)
    print(f"Analyzed {len(data['observations'])} completed runs: {output}")


if __name__ == "__main__":
    main()
