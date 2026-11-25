"""Export saved experiment measurements and figures under ignored results/."""

import argparse
from datetime import UTC, datetime
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
os.environ.setdefault(
    "MPLCONFIGDIR", str(ROOT / "results/publication-cache/matplotlib")
)


def main() -> None:
    from spark_llm_summarization.publication.summary_export import (
        export_experiment_summaries,
    )

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        type=Path,
        help="New directory under results/ (default: timestamped)",
    )
    args = parser.parse_args()
    output = args.output
    if output is None:
        timestamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
        output = Path("results/experiment-summaries") / timestamp

    try:
        manifest = export_experiment_summaries(ROOT, output)
    except (OSError, ValueError, RuntimeError, KeyError) as exc:
        parser.exit(1, f"Experiment summary export stopped: {exc}\n")

    destination = (ROOT / output).resolve()
    print(
        f"Exported {manifest['input_count']} inputs and "
        f"{manifest['rendered_asset_count']} publication assets to {destination}"
    )
    for path in manifest["missing_optional_inputs"]:
        print(f"Optional local follow-up unavailable: {path}")


if __name__ == "__main__":
    main()
