"""Review copied input-shape calibration or benchmark evidence without model loading."""

import argparse
from pathlib import Path

from spark_llm_summarization.experiments.input_volume_review import (
    BENCHMARK_SCOPES,
    analyze_input_volume,
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--analysis-root", type=Path, help="Root of the legacy named-input layout"
    )
    parser.add_argument("--campaign", type=Path, help="Stopped, verified campaign")
    parser.add_argument("--export", type=Path, help="Export from the selected campaign")
    parser.add_argument("--quality", type=Path, help="Quality assessment of the same inputs")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--purpose", choices=("calibration", "benchmark"), default="calibration"
    )
    parser.add_argument(
        "--benchmark-scope", choices=BENCHMARK_SCOPES, default="retained"
    )
    args = parser.parse_args()
    explicit_paths = (args.campaign, args.export, args.quality)
    if any(path is not None for path in explicit_paths):
        if not all(path is not None for path in explicit_paths):
            parser.error("--campaign, --export and --quality must be supplied together")
    elif args.analysis_root is None:
        parser.error("provide --analysis-root or --campaign, --export and --quality")

    data = analyze_input_volume(
        args.analysis_root,
        args.output,
        purpose=args.purpose,
        benchmark_scope=args.benchmark_scope,
        campaign=args.campaign,
        export=args.export,
        quality=args.quality,
    )
    print(f"Reviewed {data['accepted_runs']} {args.purpose} runs: {args.output}")


if __name__ == "__main__":
    main()
