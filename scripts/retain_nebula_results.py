"""Verify a completed local Nebula copy and retain its compact publication evidence."""

import argparse
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from spark_llm_summarization.publication.nebula import retain_nebula


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--study", type=Path, required=True)
    parser.add_argument("--analysis", type=Path, required=True)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    retain_nebula(args.study, args.analysis, args.archive, args.output)
    print(args.output)


if __name__ == "__main__":
    main()
