"""Restore original chart parts and workbooks in a reordered presentation copy."""

import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))


def main():
    from spark_llm_summarization.publication.chart_sources import preserve_chart_sources

    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("source", "candidate", "output", "order"):
        parser.add_argument(f"--{name}", required=True, type=Path)
    parser.add_argument(
        "--style-slide",
        action="append",
        type=int,
        default=[],
        help="Keep candidate series paint/markers and legend on this destination slide",
    )
    args = parser.parse_args()
    result = preserve_chart_sources(
        args.source,
        args.candidate,
        args.output,
        json.loads(args.order.read_text()),
        candidate_style_slides=args.style_slide,
    )
    print(json.dumps(result))


if __name__ == "__main__":
    main()
