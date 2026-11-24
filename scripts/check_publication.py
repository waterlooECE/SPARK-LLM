"""Check the maintained paper assets and PowerPoint against their evidence register."""

import argparse
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))


def main():
    from spark_llm_summarization.report_figures import checked_report_figures
    from spark_llm_summarization.publication.validation import (
        build_evidence_register,
        refresh_calibration_slide_data,
        verify_presentation,
    )

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--write-register",
        action="store_true",
        help="Publish the derived slide evidence register",
    )
    parser.add_argument(
        "--chart-display",
        action="store_true",
        help="Bind the refreshed register to the edited chart display",
    )
    args = parser.parse_args()
    if args.chart_display and not args.write_register:
        parser.error("--chart-display requires --write-register")

    checked_report_figures(ROOT)
    if args.write_register:
        refresh_calibration_slide_data(ROOT, chart_display=args.chart_display)

    register = build_evidence_register(ROOT)
    checks = verify_presentation(ROOT, register)
    path = ROOT / "docs/presentation/data/evidence-register.json"
    if args.write_register:
        path.write_text(json.dumps(register, indent=2) + "\n")
    elif json.loads(path.read_text()) != register:
        raise ValueError("Presentation evidence register is stale")

    print(json.dumps(checks, indent=2))


if __name__ == "__main__":
    main()
