"""Retain the completed AF campaign's compact publication evidence locally."""

import argparse
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))


def main() -> None:
    from spark_llm_summarization.publication.af_evidence import retain_af_evidence

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--study", type=Path, required=True)
    parser.add_argument("--analysis", type=Path, required=True)
    parser.add_argument("--audit", type=Path, required=True)
    parser.add_argument("--output", type=Path, default=ROOT / "evidence/af-natural")
    args = parser.parse_args()
    retain_af_evidence(args.study, args.analysis, args.audit, args.output)
    print(args.output)


if __name__ == "__main__":
    main()
