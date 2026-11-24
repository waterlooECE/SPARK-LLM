"""Check wider-batch request supply locally without SSH or model inference."""

import argparse
from pathlib import Path

from spark_llm_summarization.artifacts import file_sha256, write_new
from spark_llm_summarization.experiments.batch_supply import prepared_batch_supply


ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--campaign", type=Path, required=True)
    parser.add_argument("--condition", default="s2048-b1")
    parser.add_argument("--widths", type=int, nargs="+", default=[15, 16, 24, 32])
    parser.add_argument("--cache-dir", type=Path, default=ROOT / "data/huggingface")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.output.resolve().is_relative_to(args.campaign.resolve()):
        parser.error("Write the screen outside the frozen campaign directory")

    if args.output.exists():
        parser.error("Output already exists; choose a new JSON path")

    result = prepared_batch_supply(
        args.campaign,
        condition_id=args.condition,
        widths=args.widths,
        cache_dir=args.cache_dir,
    )
    sources = (
        "scripts/check_batch_supply.py",
        "src/spark_llm_summarization/experiments/batch_supply.py",
        "src/spark_llm_summarization/experiments/admission.py",
        "src/spark_llm_summarization/execution/spark.py",
        "src/spark_llm_summarization/summarization/batching.py",
        "src/spark_llm_summarization/summarization/streaming.py",
        "src/spark_llm_summarization/summarization/merge.py",
        "src/spark_llm_summarization/summarization/prompting.py",
    )
    result["source_files"] = {name: file_sha256(ROOT / name) for name in sources}
    write_new(args.output, result)

    print("Width  Chunk batches  Mean width  Full batches")
    for summary in result["widths"]:
        print(
            f"{summary['width']:>5}  {summary['chunk_batches']:>13}  "
            f"{summary['mean_chunk_width']:>10.2f}  "
            f"{summary['full_chunk_batch_fraction']:>11.1%}"
        )

    print(args.output)


if __name__ == "__main__":
    main()
