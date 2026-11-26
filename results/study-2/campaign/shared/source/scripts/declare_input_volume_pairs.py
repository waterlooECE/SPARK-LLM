"""Save every planned input-volume output comparison before measured execution."""

import argparse
from pathlib import Path

from spark_llm_summarization.artifacts import read_json, write_new
from spark_llm_summarization.experiments.chunk_sizes import input_volume_requirements
from spark_llm_summarization.experiments.runner import load_campaign


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--campaign", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    campaign = args.campaign.resolve()
    if args.output.resolve().is_relative_to(campaign):
        parser.error("Write requirements outside the frozen campaign")

    plan = load_campaign(campaign)
    requirements = input_volume_requirements(
        plan, lambda name: read_json(campaign / name)
    )
    write_new(args.output, requirements)
    print(f"Declared {len(requirements['comparisons'])} required output pairs")


if __name__ == "__main__":
    main()
