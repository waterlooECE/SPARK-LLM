"""CPU-only parity with the pinned upstream loader and real Qwen tokenization."""

import argparse
import ast
from itertools import zip_longest
import json
import logging
from pathlib import Path
from types import SimpleNamespace

from huggingface_hub import hf_hub_download

from spark_llm_summarization.config import load_config
from spark_llm_summarization.data.govreport import iter_raw_files, resolve_raw_files
from spark_llm_summarization.data.tokenization import QwenTokenizer


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="configs/default.toml")
    parser.add_argument("--fixture-dir", type=Path)
    parser.add_argument("--download", action="store_true")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    if args.output.exists():
        parser.error("Output must be a new file")

    config = load_config(args.config)
    dataset = config["dataset"]
    reference = hf_hub_download(
        dataset["name"],
        repo_type="dataset",
        filename="gov_report.py",
        revision=dataset["revision"],
        cache_dir=dataset.get("cache_dir") or None,
        local_files_only=not args.download,
    )
    tree = ast.parse(Path(reference).read_text())

    recursive = next(
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name == "_recursive_load"
    )
    builder = next(
        node
        for node in tree.body
        if isinstance(node, ast.ClassDef) and node.name == "GovReport"
    )
    generate = next(
        node
        for node in builder.body
        if isinstance(node, ast.FunctionDef) and node.name == "_generate_examples"
    )
    namespace = {"json": json, "logger": logging.getLogger("govreport-reference")}
    exec(
        compile(
            ast.Module(body=[recursive, generate], type_ignores=[]), reference, "exec"
        ),
        namespace,
    )

    if args.fixture_dir:
        paths = {
            source: args.fixture_dir / f"{source.lower()}_train.jsonl"
            for source in ("GAO", "CRS")
        }
    else:
        paths = resolve_raw_files(
            dataset_name=dataset["name"],
            split=dataset["split"],
            revision=dataset["revision"],
            cache_dir=dataset.get("cache_dir") or None,
            local_files_only=not args.download,
        )

    upstream = namespace["_generate_examples"](
        SimpleNamespace(config=SimpleNamespace(name="plain_text")),
        paths["GAO"],
        paths["CRS"],
    )
    count = 0

    for actual, expected in zip_longest(iter_raw_files(paths), upstream):
        if actual is None or expected is None:
            raise AssertionError("Dataset readers produced different record counts")

        identifier, row = expected

        if (actual.document_id, actual.text, actual.reference_summary) != (
            identifier,
            row["document"],
            row["summary"],
        ):
            raise AssertionError(
                f"Canonical plain_text mapping differs for {identifier}"
            )

        count += 1

    if count == 0:
        raise AssertionError("Parity check processed no reports")

    tokenizer = QwenTokenizer(
        model_name=config["model"]["name"],
        revision=config["model"]["revision"],
        cache_dir=config["cache"]["model_dir"] or None,
        local_files_only=not args.download,
    )
    text = "Résumé 中文.\n" + "source " * 40000
    tokens = tokenizer.tokenize_text(text)

    if len(tokens) <= config["model"]["context_window"]:
        raise AssertionError("Long-source test did not exceed the model context")

    if (
        tokenizer._tokenizer.decode(
            tokens, skip_special_tokens=False, clean_up_tokenization_spaces=False
        )
        != text
    ):
        raise AssertionError("Tokenization lost source text")

    if tokenizer.tokenize_text(text) != tokens:
        raise AssertionError("Tokenization was not repeatable")

    report = {
        "plain_text_parity_reports": count,
        "dataset_revision": dataset["revision"],
        "tokenizer_revision": config["model"]["revision"],
        "long_source_tokens": len(tokens),
        "lossless_round_trip": True,
        "repeatable_tokenization": True,
        "gpu_required": False,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)

    with args.output.open("x") as stream:
        stream.write(json.dumps(report, indent=2) + "\n")

    print(json.dumps(report, indent=2))
    print("DATA_PREPARATION_CHECK_OK")


if __name__ == "__main__":
    main()
