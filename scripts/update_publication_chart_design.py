"""Build a candidate deck with the maintained native chart display."""

import argparse
from pathlib import Path
import sys


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))


def main():
    from spark_llm_summarization.publication.native_chart_design import (
        apply_native_chart_design,
        read_chart_design_inputs,
    )

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--manifest",
        type=Path,
        default=ROOT / "docs/presentation/data/slide-manifest.json",
    )
    options = parser.parse_args()

    inputs = read_chart_design_inputs(ROOT, options.manifest)
    count = apply_native_chart_design(options.source, options.output, *inputs)
    print(f"Updated {count} native charts: {options.output}")


if __name__ == "__main__":
    main()
