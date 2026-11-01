"""Regenerate paper figures, tables and shared presentation data from local evidence."""

import argparse
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
os.environ.setdefault(
    "MPLCONFIGDIR", str(ROOT / "results/publication-cache/matplotlib")
)


def main():
    from spark_llm_summarization.report_figures import render_report_figures

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output", required=True, type=Path, help="New asset directory"
    )
    args = parser.parse_args()

    try:
        manifest = render_report_figures(ROOT, args.output)
    except (OSError, ValueError, RuntimeError) as exc:
        parser.exit(1, f"Publication asset error: {exc}\n")

    print(f"Rendered {len(manifest['output_files'])} publication assets: {args.output}")


if __name__ == "__main__":
    main()
