"""Expose shared study defaults to the Make compatibility adapter."""

import argparse
from pathlib import Path
import sys


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from spark_llm_summarization.experiments.catalog import make_fields


ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("study")
    args = parser.parse_args()

    try:
        print(make_fields(ROOT, args.study))
    except (OSError, ValueError) as error:
        parser.exit(2, f"Study catalog error: {error}\n")


if __name__ == "__main__":
    main()
