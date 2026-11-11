"""Prepare saved inputs, download evaluation assets, or score locally on CPU."""

import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from spark_llm_summarization.measurement.longdoc_assets import download_assets
from spark_llm_summarization.measurement.longdoc_factscore import (
    prepare_pilot,
    score_pilot,
)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    prepare = commands.add_parser("prepare", help="Freeze inputs without loading models")
    prepare.add_argument("--campaign", type=Path, required=True)
    prepare.add_argument("--output", type=Path, required=True)
    prepare.add_argument("--run-id", action="append", required=True)
    prepare.add_argument("--document-id", action="append")
    prepare.add_argument("--sample-count", type=int, default=3)
    prepare.add_argument("--seed", type=int, default=852504)

    download = commands.add_parser("download-models", help="Fetch pinned public assets")
    download.add_argument("--assets", type=Path, required=True)

    score = commands.add_parser("score", help="Score prepared inputs offline on CPU")
    score.add_argument("--inputs", type=Path, required=True)
    score.add_argument("--assets", type=Path, required=True)
    score.add_argument("--output", type=Path, required=True)
    score.add_argument("--threads", type=int, default=2)
    args = parser.parse_args()

    try:
        if args.command == "prepare":
            result = prepare_pilot(
                args.campaign, args.output, args.run_id,
                document_ids=args.document_id,
                sample_count=args.sample_count,
                seed=args.seed,
            )
            print(f"Prepared {len(result['cases'])} saved source/summary pairs")
        elif args.command == "download-models":
            result = download_assets(args.assets)
            print(f"Verified {len(result['files'])} local evaluation asset files")
        else:
            from spark_llm_summarization.measurement.longdoc_backend import LongDocBackend

            result = score_pilot(
                args.inputs, args.output,
                lambda: LongDocBackend(args.assets, threads=args.threads),
            )
            print(json.dumps({
                key: result[key] for key in (
                    "complete", "requested_pairs", "unique_outputs",
                    "scored_unique_outputs", "failed_unique_outputs",
                    "truncated_unique_outputs", "setup_error",
                )
            }, indent=2))
            if not result["complete"]:
                parser.exit(1, "Pilot incomplete; inspect report.json and scores.jsonl\n")
    except (OSError, ValueError, KeyError, TypeError) as error:
        parser.exit(1, f"LongDocFACTScore pilot error: {error}\n")


if __name__ == "__main__":
    main()
