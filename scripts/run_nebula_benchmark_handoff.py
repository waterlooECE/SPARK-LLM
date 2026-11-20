"""Run the separately captured, pilot-gated 14B benchmark continuation."""

import argparse
import json
from pathlib import Path

from spark_llm_summarization.experiments.nebula_benchmark_handoff import run_handoff


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", type=Path, required=True)
    parser.add_argument("--check-only", action="store_true")
    args = parser.parse_args()
    print(json.dumps(run_handoff(args.plan, check_only=args.check_only)), flush=True)
