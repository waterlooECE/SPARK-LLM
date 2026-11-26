"""Audit complete-job pilots and capacity proofs; estimate exact matching conditions."""

import argparse
from pathlib import Path

from spark_llm_summarization.artifacts import write_new
from spark_llm_summarization.experiments.calibration import calibration_report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=Path, nargs="+", required=True)
    parser.add_argument("--capacity", type=Path, nargs="*", default=[])
    parser.add_argument("--campaign", type=Path)
    parser.add_argument("--reserve-fraction", type=float, default=0.2)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    report = calibration_report(
        args.runs,
        campaign=args.campaign,
        capacity_proofs=args.capacity,
        reserve_fraction=args.reserve_fraction,
    )
    write_new(args.output, report)
    print(
        f"CALIBRATION_REPORT_OK accepted_pilots={len(report['runs'])} "
        f"rejected={len(report['rejected_runs'])} budget_complete={report['budget_complete']}"
    )


if __name__ == "__main__":
    main()
