"""Index pinned GovReport, create candidate workloads, or replay their inputs."""

import argparse
import hashlib
from importlib import metadata
import json
from pathlib import Path
import sys

from spark_llm_summarization.config import load_config
from spark_llm_summarization.data.govreport import iter_raw_files, resolve_raw_files
from spark_llm_summarization.data.workloads import (
    build_corpus_index,
    build_natural_workload,
    build_workloads,
    verify_workloads,
)
from spark_llm_summarization.data.tokenization import QwenTokenizer


def file_hash(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def write_json(path, value):
    text = json.dumps(value, indent=2, sort_keys=True, allow_nan=False) + "\n"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8") as stream:
        stream.write(text)


def source_options(config, *, download=False):
    dataset = config["dataset"]

    return {
        "dataset_name": dataset["name"],
        "split": dataset["split"],
        "revision": dataset["revision"],
        "cache_dir": dataset.get("cache_dir") or None,
        "local_files_only": not download,
    }


def dataset_identity(config):
    return {
        key: config["dataset"][key] for key in ("name", "config", "split", "revision")
    }


def tokenizer_identity(config):
    versions = {name: metadata.version(name) for name in ("transformers", "tokenizers")}
    for name, version in versions.items():
        if version != config["runtime"]["packages"][name]:
            raise ValueError(
                f"Expected {name} {config['runtime']['packages'][name]}, found {version}"
            )

    return {
        "name": config["model"]["name"],
        "revision": config["model"]["revision"],
        "add_special_tokens": False,
        "packages": versions,
    }


def tokenizer_for(config, *, download=False):
    return QwenTokenizer(
        model_name=config["model"]["name"],
        revision=config["model"]["revision"],
        cache_dir=config["cache"]["model_dir"] or None,
        local_files_only=not download,
    )


def main():
    """Prepare or verify pinned workload manifests, including raw-file checksums."""
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    index = sub.add_parser(
        "index", help="Tokenize canonical reports and save source metadata"
    )
    index.add_argument("--config", default="configs/default.toml")
    index.add_argument("--output", type=Path, required=True)
    index.add_argument(
        "--download",
        action="store_true",
        help="Allow pinned data/tokenizer downloads during preparation",
    )
    select = sub.add_parser(
        "select", help="Select candidate calibration and matched evaluation inputs"
    )
    select.add_argument("--index", type=Path, required=True)
    select.add_argument("--output", type=Path, required=True)
    select.add_argument("--documents", type=int, default=48)
    select.add_argument("--calibration-documents", type=int, default=8)
    select.add_argument("--seed", type=int, default=42)
    select.add_argument("--gao-documents", type=int)
    select.add_argument("--mean-source-tokens", type=float)
    select.add_argument("--target-cvs", type=float, nargs=3, default=(0.1, 0.5, 1.0))
    select.add_argument("--token-tolerance", type=float, default=0.02)
    natural = sub.add_parser(
        "natural",
        help="Sample unchanged reports without length targets, excluding calibration",
    )
    natural.add_argument("--index", type=Path, required=True)
    natural.add_argument("--calibration", type=Path, required=True)
    natural.add_argument("--documents", type=int, default=48)
    natural.add_argument("--seed", type=int, default=42)
    natural.add_argument("--output", type=Path, required=True)
    family = sub.add_parser(
        "sizes",
        help="Select comparable unchanged-document workload sizes from a reference profile",
    )
    family.add_argument("--index", type=Path, required=True)
    family.add_argument("--reference", type=Path, required=True)
    family.add_argument("--calibration", type=Path, required=True)
    family.add_argument("--sizes", type=int, nargs="+", required=True)
    family.add_argument("--seed", type=int, default=42)
    family.add_argument("--mean-tolerance", type=float, default=0.02)
    family.add_argument("--cv-tolerance", type=float, default=0.15)
    family.add_argument("--quantile-tolerance", type=float, default=0.25)
    family.add_argument("--output", type=Path, required=True)
    verify = sub.add_parser(
        "verify",
        help="Reload selected unchanged reports and recheck exact tokens/hashes",
    )
    verify.add_argument("--config", default="configs/default.toml")
    verify.add_argument("--manifests", type=Path, nargs="+", required=True)
    args = parser.parse_args()

    if args.command in {"index", "select", "natural", "sizes"} and args.output.exists():
        parser.error(f"Refusing to overwrite existing output: {args.output}")

    if args.command == "natural":
        index_bytes, calibration_bytes = (
            args.index.read_bytes(),
            args.calibration.read_bytes(),
        )
        manifest = build_natural_workload(
            json.loads(index_bytes),
            json.loads(calibration_bytes),
            document_count=args.documents,
            seed=args.seed,
        )
        manifest["corpus_index_sha256"] = hashlib.sha256(index_bytes).hexdigest()
        manifest["calibration_manifest_sha256"] = hashlib.sha256(
            calibration_bytes
        ).hexdigest()
        write_json(args.output, manifest)
        print(json.dumps(manifest["statistics"], indent=2))

        return

    if args.command == "sizes":
        from spark_llm_summarization.data.size_workloads import build_size_family

        members = build_size_family(
            json.loads(args.index.read_text()),
            json.loads(args.reference.read_text()),
            json.loads(args.calibration.read_text()),
            args.sizes,
            seed=args.seed,
            mean_tolerance=args.mean_tolerance,
            cv_tolerance=args.cv_tolerance,
            quantile_tolerance=args.quantile_tolerance,
        )
        args.output.mkdir(parents=True, exist_ok=False)
        for count, manifest in members.items():
            write_json(args.output / f"n{count}.json", manifest)

        print(json.dumps({n: m["statistics"] for n, m in members.items()}, indent=2))

        return

    if args.command == "select":
        corpus = json.loads(args.index.read_text())
        manifests = build_workloads(
            corpus,
            document_count=args.documents,
            calibration_count=args.calibration_documents,
            seed=args.seed,
            gao_count=args.gao_documents,
            target_mean=args.mean_source_tokens,
            target_cvs=args.target_cvs,
            token_tolerance=args.token_tolerance,
        )
        args.output.mkdir(parents=True, exist_ok=False)
        digest = file_hash(args.index)
        for name, manifest in manifests.items():
            manifest["corpus_index_sha256"] = digest
            write_json(args.output / f"{name}.json", manifest)

        print(
            json.dumps(
                {name: m["statistics"] for name, m in manifests.items()}, indent=2
            )
        )

        return

    config = load_config(args.config)

    if config["dataset"]["config"] != "plain_text":
        raise ValueError("Only plain_text is implemented")

    identity = tokenizer_identity(config)

    if args.command == "index":
        paths = resolve_raw_files(**source_options(config, download=args.download))
        suffix = (
            "valid"
            if config["dataset"]["split"] == "validation"
            else config["dataset"]["split"]
        )
        provenance = {
            "dataset": dataset_identity(config),
            "tokenizer": identity,
            "raw_files": {
                f"data/{source.lower()}_{suffix}.jsonl": {
                    "sha256": file_hash(path),
                    "size_bytes": path.stat().st_size,
                }
                for source, path in paths.items()
            },
        }
        corpus = build_corpus_index(
            iter_raw_files(paths),
            tokenizer_for(config, download=args.download),
            metadata=provenance,
            on_progress=lambda count: print(
                f"Indexed {count} reports", file=sys.stderr, flush=True
            ),
        )
        write_json(args.output, corpus)
        print(json.dumps(corpus["statistics"], indent=2))
    else:
        manifests = {}
        for path in args.manifests:
            manifest = json.loads(path.read_text())

            if (
                manifest["metadata"]["dataset"] != dataset_identity(config)
                or manifest["metadata"]["tokenizer"] != identity
            ):
                raise ValueError(
                    f"Dataset/tokenizer identity differs from configuration: {path}"
                )

            if path.stem in manifests:
                raise ValueError(f"Duplicate manifest label: {path.stem}")

            manifests[path.stem] = manifest

        paths = resolve_raw_files(**source_options(config))

        expected = next(iter(manifests.values()))["metadata"]["raw_files"]

        if any(m["metadata"]["raw_files"] != expected for m in manifests.values()):
            raise ValueError("Manifests refer to different raw corpus files")

        suffix = (
            "valid"
            if config["dataset"]["split"] == "validation"
            else config["dataset"]["split"]
        )
        for source, path in paths.items():
            entry = expected[f"data/{source.lower()}_{suffix}.jsonl"]

            if (
                file_hash(path) != entry["sha256"]
                or path.stat().st_size != entry["size_bytes"]
            ):
                raise ValueError(f"Raw corpus checksum changed: {path}")

        selected = verify_workloads(
            manifests, iter_raw_files(paths), tokenizer_for(config)
        )
        print(
            json.dumps(
                {"verified": {name: len(docs) for name, docs in selected.items()}},
                indent=2,
            )
        )


if __name__ == "__main__":
    main()
