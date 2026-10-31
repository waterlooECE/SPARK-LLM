"""Create complete chunk/merge call graphs from a saved workload, without a GPU."""

import argparse
from dataclasses import asdict
import hashlib
from importlib import metadata
import json
from pathlib import Path

from spark_llm_summarization.config import load_config
from spark_llm_summarization.summarization.inference import get_worker_summarizer
from spark_llm_summarization.summarization.merge import build_merge_plan


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="configs/default.toml")
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    if args.output.exists():
        parser.error("Output must be a new file")

    config = load_config(args.config)
    manifest_bytes = args.manifest.read_bytes()
    manifest = json.loads(manifest_bytes)

    if (
        manifest["metadata"]["tokenizer"]["name"],
        manifest["metadata"]["tokenizer"]["revision"],
    ) != (config["model"]["name"], config["model"]["revision"]):
        raise ValueError("Manifest and configured tokenizer differ")

    for name, version in manifest["metadata"]["tokenizer"]["packages"].items():
        if (
            metadata.version(name) != version
            or config["runtime"]["packages"][name] != version
        ):
            raise ValueError(f"Tokenizer dependency differs from the manifest: {name}")

    if any(
        type(row["source_token_count"]) is not int or row["source_token_count"] <= 0
        for row in manifest["documents"]
    ):
        raise ValueError("Manifest source lengths must be positive integers")

    summarizer = get_worker_summarizer(config)
    size = config["chunking"]["max_source_tokens"]
    plans = [
        build_merge_plan(
            row["document_id"],
            (row["source_token_count"] + size - 1) // size,
            fan_in=summarizer.merge_fan_in,
            max_summary_tokens=summarizer.max_new_tokens,
        )
        for row in manifest["documents"]
    ]

    if not plans or len({plan.document_id for plan in plans}) != len(plans):
        raise ValueError("Manifest must contain distinct nonempty documents")

    report = {
        "format_version": 1,
        "manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
        "config_sha256": hashlib.sha256(Path(args.config).read_bytes()).hexdigest(),
        "tokenizer_revision": config["model"]["revision"],
        "source_chunk_tokens": size,
        "request_budget": summarizer.formatter.description(),
        "document_count": len(plans),
        "chunk_calls": sum(p.chunk_count for p in plans),
        "merge_calls": sum(len(p.nodes) for p in plans),
        "plans": [asdict(p) for p in plans],
        "model_load_count": summarizer.model_load_count,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)

    with args.output.open("x") as stream:
        stream.write(json.dumps(report, indent=2) + "\n")

    print(json.dumps({k: v for k, v in report.items() if k != "plans"}, indent=2))


if __name__ == "__main__":
    main()
