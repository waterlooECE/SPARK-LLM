"""Run the streaming benchmark after the active 14B workflow finishes."""

import argparse
from pathlib import Path

from spark_llm_summarization.experiments.nebula_streaming_handoff import (
    run_streaming_handoff,
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", type=Path, required=True)
    args = parser.parse_args()
    run_streaming_handoff(args.plan)


if __name__ == "__main__":
    main()
