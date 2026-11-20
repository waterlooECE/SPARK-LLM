"""Recount fixed Study 9 sources with a selected pinned tokenizer on CPU."""

import argparse
from copy import deepcopy
import json
from pathlib import Path
import tomllib

from spark_llm_summarization.artifacts import digest, file_sha256, json_bytes
from spark_llm_summarization.config import load_config
from spark_llm_summarization.data.govreport import iter_raw_files, resolve_raw_files
from spark_llm_summarization.data.identity import dataset_identity, tokenizer_identity
from spark_llm_summarization.data.retokenization import retokenize_workloads
from spark_llm_summarization.data.tokenization import QwenTokenizer
from spark_llm_summarization.summarization.prompting import formatter_from_config


ROOT = Path(__file__).resolve().parents[1]
PRESETS = {
    "7b": (
        "configs/nebula-7b.toml",
        "configs/experiments/nebula/input-shape-7b.toml",
    ),
    "14b": (
        "configs/nebula-14b.toml",
        "configs/experiments/nebula/qwen-14b-calibration.json",
    ),
    "32b": (
        "configs/nebula-32b.toml",
        "configs/experiments/nebula/qwen-32b-calibration.json",
    ),
}
PARENTS = {
    "natural-500.json": "configs/workloads/reduced-500/natural-500.json",
    "calibration.json": "configs/workloads/af/calibration-source-guard.json",
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model", choices=PRESETS, default="7b")
    parser.add_argument("--cache-dir", type=Path, default=ROOT / "data/huggingface")
    parser.add_argument("--output", type=Path)
    parser.add_argument(
        "--download",
        action="store_true",
        help="Fetch pinned data and tokenizer assets; no model weights",
    )
    parser.add_argument(
        "--verify",
        action="store_true",
        help="Recount and compare without rewriting saved outputs",
    )
    args = parser.parse_args()
    if args.output is None:
        args.output = ROOT / "configs/workloads" / ("qwen-" + args.model)

    if not args.verify and args.output.exists():
        parser.error("Output already exists; use --verify or a new directory")

    config_name, specification_name = PRESETS[args.model]
    config = load_config(ROOT / config_name)
    identity = tokenizer_identity(config)
    parent_bytes = {name: (ROOT / path).read_bytes() for name, path in PARENTS.items()}
    parents = {name: json.loads(content) for name, content in parent_bytes.items()}
    expected_raw = next(iter(parents.values()))["metadata"]["raw_files"]
    for parent in parents.values():
        if (
            parent["metadata"]["dataset"] != dataset_identity(config)
            or parent["metadata"]["raw_files"] != expected_raw
        ):
            raise ValueError("Parent workloads refer to different pinned source files")

    paths = resolve_raw_files(
        dataset_name=config["dataset"]["name"],
        revision=config["dataset"]["revision"],
        split=config["dataset"]["split"],
        cache_dir=str(args.cache_dir),
        local_files_only=not args.download,
    )
    for source, path in paths.items():
        expected = expected_raw[f"data/{source.lower()}_train.jsonl"]
        if (
            path.stat().st_size != expected["size_bytes"]
            or file_sha256(path) != expected["sha256"]
        ):
            raise ValueError(f"Pinned raw source file changed: {source}")

    tokenizer = QwenTokenizer(
        model_name=identity["name"],
        revision=identity["revision"],
        cache_dir=str(args.cache_dir),
        local_files_only=not args.download,
    )
    manifests = retokenize_workloads(
        parents, iter_raw_files(paths), tokenizer, identity=identity
    )
    calibration_bytes = json_bytes(manifests["calibration.json"])
    manifests["natural-500.json"]["calibration_manifest_sha256"] = digest(
        calibration_bytes
    )
    payloads = {name: json_bytes(manifest) for name, manifest in manifests.items()}

    specification_path = ROOT / specification_name
    if specification_path.suffix == ".json":
        specification = json.loads(specification_path.read_text())
        limits = {size for size, _ in specification["shapes"]}
    else:
        specification = tomllib.loads(specification_path.read_text())
        limits = {row["chunk_source_tokens"] for row in specification["conditions"]}

    budgets = {}
    for limit in sorted(limits):
        shape = deepcopy(config)
        shape["chunking"]["max_source_tokens"] = limit
        budgets[str(limit)] = formatter_from_config(
            shape, tokenizer=tokenizer.backend
        ).description()

    report = dict(
        format_version=1,
        model=config["model"],
        inputs={path: digest(parent_bytes[name]) for name, path in PARENTS.items()},
        configuration_sha256=file_sha256(ROOT / config_name),
        specification_sha256=file_sha256(specification_path),
        tokenizer=identity,
        request_budgets=budgets,
        files={name: digest(content) for name, content in payloads.items()},
        gpu_readiness=False,
    )
    payloads["preparation.json"] = json_bytes(report)
    if args.verify:
        for name, expected in payloads.items():
            if (args.output / name).read_bytes() != expected:
                raise ValueError(
                    f"{args.model.upper()} workload replay differs: {name}"
                )
    else:
        args.output.mkdir(parents=True, exist_ok=False)
        for name, content in payloads.items():
            with (args.output / name).open("xb") as output:
                output.write(content)

    action = "VERIFIED" if args.verify else "CREATED"
    print(f"{args.model.upper()}_WORKLOADS_{action}")
    for name, manifest in manifests.items():
        print(name, manifest["statistics"])


if __name__ == "__main__":
    main()
