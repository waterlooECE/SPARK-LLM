"""Measure one workload's CPU preparation, peak RSS and serialized Spark payloads."""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path


def _source_hashes():
    from spark_llm_summarization.artifacts import file_sha256
    from spark_llm_summarization.experiments import preparation_preflight

    package = Path(preparation_preflight.__file__).resolve().parents[1]
    hashes = {
        "src/spark_llm_summarization/" + str(path.relative_to(package)): file_sha256(
            path
        )
        for path in sorted(package.rglob("*.py"))
    }
    hashes["scripts/preflight_preparation.py"] = file_sha256(__file__)

    return hashes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--partitions", type=int, nargs="+", default=[3, 12, 48])
    args = parser.parse_args()

    if args.output.exists():
        parser.error("Output already exists; use a new receipt path")

    os.environ["CUDA_VISIBLE_DEVICES"] = ""
    os.environ["HF_HUB_OFFLINE"] = "1"
    os.environ["TRANSFORMERS_OFFLINE"] = "1"

    from spark_llm_summarization.artifacts import (
        file_sha256,
        fingerprint,
        read_json,
        write_new,
    )
    from spark_llm_summarization.config import load_config
    from spark_llm_summarization.experiments.preparation_preflight import (
        preflight_preparation,
    )

    input_hashes = {
        "config": file_sha256(args.config),
        "manifest": file_sha256(args.manifest),
    }
    source_hashes = _source_hashes()
    receipt = preflight_preparation(
        load_config(args.config),
        read_json(args.manifest),
        partition_counts=args.partitions,
    )

    if (
        input_hashes
        != {
            "config": file_sha256(args.config),
            "manifest": file_sha256(args.manifest),
        }
        or source_hashes != _source_hashes()
    ):
        raise ValueError(
            "Preflight inputs or implementation changed during preparation"
        )

    receipt.update(
        completed_at=datetime.now(timezone.utc).isoformat(),
        input_file_sha256=input_hashes,
        source_files=source_hashes,
        source_sha256=fingerprint(source_hashes),
    )
    write_new(args.output, receipt)
    print(json.dumps({"output": str(args.output), "sha256": file_sha256(args.output)}))


if __name__ == "__main__":
    main()
