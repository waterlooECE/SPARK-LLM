"""Save all planned fixed-width partition-count output pairs before execution."""

import argparse
from pathlib import Path

from spark_llm_summarization.artifacts import read_json, write_new
from spark_llm_summarization.experiments.runner import load_campaign
from spark_llm_summarization.experiments.sensitivity import partition_count_requirements


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--campaign", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    campaign = args.campaign.resolve()
    if args.output.resolve().is_relative_to(campaign):
        parser.error("Write requirements outside the frozen campaign")

    plan = load_campaign(campaign)
    requirements = partition_count_requirements(
        plan, lambda name: read_json(campaign / name)
    )
    write_new(args.output, requirements)
    print(f"Declared {len(requirements['comparisons'])} required output pairs")


if __name__ == "__main__":
    main()
