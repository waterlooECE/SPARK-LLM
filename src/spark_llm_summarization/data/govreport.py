"""Pinned raw-file adapter matching GovReport's canonical plain_text config.

Reference: launch/gov_report/gov_report.py at DEFAULT_DATASET_REVISION.
Resolve raw files at that commit, rather than the reference script's main URLs.
"""

from __future__ import annotations

import json
from pathlib import Path
import re

from spark_llm_summarization.models import Document

DEFAULT_DATASET_NAME = "launch/gov_report"
DEFAULT_DATASET_CONFIG = "plain_text"
DEFAULT_DATASET_SPLIT = "train"
DEFAULT_DATASET_REVISION = "32feeaede49fed993aef070bc4da09263fd0429a"


def _sections(section: dict, *, keep_letter: bool):
    if section["section_title"] != "Letter" or keep_letter:
        title = " ".join(section["section_title"].split())
        paragraphs = "\n".join(" ".join(p.split()) for p in section["paragraphs"])
        yield title + " " + paragraphs if paragraphs else title

    for child in section["subsections"]:
        yield from _sections(child, keep_letter=keep_letter)


def document_from_raw(row: dict, source: str) -> Document:
    """Preserve the upstream plain_text mapping, including Letter handling."""
    if source == "GAO":
        parts = [
            text
            for section in row["report"]
            for text in _sections(section, keep_letter=False)
        ]
        summaries = [
            "\n".join(" ".join(p.split()) for p in section["paragraphs"])
            for section in row["highlight"]
            if " ".join(section["section_title"].split()) != "What GAO Recommends"
        ]
    elif source == "CRS":
        parts = list(_sections(row["reports"], keep_letter=True))
        summaries = ["\n".join(" ".join(p.split()) for p in row["summary"])]
    else:
        raise ValueError(f"Unsupported GovReport source: {source!r}")

    if not isinstance(row["id"], str) or not row["id"]:
        raise ValueError("GovReport document ID must be a nonempty string")

    return Document(
        f"{source}_{row['id']}",
        source,
        " ".join(parts).replace("\n", " ").strip(),
        " ".join(summaries).replace("\n", " ").strip(),
    )


def resolve_raw_files(
    *,
    dataset_name=DEFAULT_DATASET_NAME,
    split=DEFAULT_DATASET_SPLIT,
    revision=DEFAULT_DATASET_REVISION,
    cache_dir=None,
    local_files_only=True,
) -> dict[str, Path]:
    if split not in {"train", "validation", "test"}:
        raise ValueError(f"Unsupported GovReport split: {split!r}")

    if not isinstance(revision, str) or not re.fullmatch(r"[0-9a-f]{40}", revision):
        raise ValueError("Dataset revision must be a full commit SHA")

    from huggingface_hub import hf_hub_download

    suffix = "valid" if split == "validation" else split

    return {
        source: Path(
            hf_hub_download(
                repo_id=dataset_name,
                repo_type="dataset",
                filename=f"data/{source.lower()}_{suffix}.jsonl",
                revision=revision,
                cache_dir=cache_dir,
                local_files_only=local_files_only,
            )
        )
        for source in ("GAO", "CRS")
    }


def iter_raw_files(paths: dict[str, Path]):
    seen = set()

    for source in ("GAO", "CRS"):
        with paths[source].open(encoding="utf-8") as stream:
            for number, line in enumerate(stream, 1):
                if not line.strip():
                    continue

                try:
                    document = document_from_raw(json.loads(line), source)
                except (KeyError, TypeError, ValueError) as exc:
                    raise ValueError(
                        f"Invalid {source} record at line {number}: {exc}"
                    ) from exc

                if document.document_id in seen:
                    raise ValueError(f"Duplicate document ID: {document.document_id}")

                seen.add(document.document_id)
                yield document


def iter_govreport(
    *,
    dataset_name=DEFAULT_DATASET_NAME,
    config_name=DEFAULT_DATASET_CONFIG,
    split=DEFAULT_DATASET_SPLIT,
    revision=DEFAULT_DATASET_REVISION,
    cache_dir=None,
    local_files_only=True,
):
    if config_name != "plain_text":
        raise ValueError(
            "This adapter implements only the canonical plain_text configuration"
        )

    yield from iter_raw_files(
        resolve_raw_files(
            dataset_name=dataset_name,
            split=split,
            revision=revision,
            cache_dir=cache_dir,
            local_files_only=local_files_only,
        )
    )
