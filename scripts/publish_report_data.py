"""Prepare checked report input records without changing retained evidence."""

import argparse
from pathlib import Path
import sys


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from spark_llm_summarization.report_data import publish_report_data


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output", required=True, type=Path, help="New local directory"
    )
    args = parser.parse_args()

    try:
        manifest = publish_report_data(args.output)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        parser.exit(1, f"Report data publication stopped: {exc}\n")

    print(
        f"Prepared {len(manifest['output_files'])} report input records: {args.output}"
    )


if __name__ == "__main__":
    main()
