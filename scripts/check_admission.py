"""Screen rolling admission on CPU without Spark, inference or timing estimates."""

import argparse
import json
from pathlib import Path

from spark_llm_summarization.artifacts import file_sha256, write_new
from spark_llm_summarization.experiments.admission import (
    campaign_screen,
    fixture_screen,
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--campaign", type=Path, action="append", default=[])
    parser.add_argument(
        "--output",
        type=Path,
        required=True,
        help="New JSON file outside the input campaign directories",
    )
    args = parser.parse_args()
    if any(
        args.output.resolve().is_relative_to(path.resolve()) for path in args.campaign
    ):
        parser.error("Write the screen output outside every input campaign")

    campaigns = [campaign_screen(path) for path in args.campaign]
    fixtures = fixture_screen()
    cases = fixtures + [case for campaign in campaigns for case in campaign["cases"]]
    summary = dict(
        cases=len(cases),
        baseline_mismatches=sum(
            not case["baseline_matches_production"] for case in cases
        ),
        changed_dispatch_cases=sum(case["dispatch_changes"] is True for case in cases),
    )
    package_source = Path(__file__).resolve().parents[1]
    sources = (
        "scripts/check_admission.py",
        "src/spark_llm_summarization/experiments/admission.py",
        "src/spark_llm_summarization/summarization/batching.py",
        "src/spark_llm_summarization/summarization/merge.py",
    )
    write_new(
        args.output,
        dict(
            kind="cpu_admission_mechanism_screen",
            summary=summary,
            interpretation="Arrival FIFO after batch completion, with scalar merges. Compare refill rules only when the modeled window exactly matches production call ordering. Changed dispatch is a mechanism observation, not a GPU throughput or quality result.",
            source_files={name: file_sha256(package_source / name) for name in sources},
            fixtures=fixtures,
            campaigns=campaigns,
        ),
    )
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
