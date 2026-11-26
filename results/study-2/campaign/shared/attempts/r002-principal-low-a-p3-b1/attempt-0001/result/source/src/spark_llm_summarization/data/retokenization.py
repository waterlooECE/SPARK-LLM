"""Recount fixed source selections with a separately pinned tokenizer."""

from collections.abc import Iterable
from copy import deepcopy

from spark_llm_summarization.artifacts import fingerprint
from spark_llm_summarization.data.workload_manifest import (
    validate_workload_manifest,
    workload_statistics,
)
from spark_llm_summarization.data.workloads import document_metadata
from spark_llm_summarization.models import Document


def retokenize_workloads(
    manifests: dict[str, dict],
    documents: Iterable[Document],
    tokenizer,
    *,
    identity: dict,
) -> dict[str, dict]:
    """Preserve selected sources and order; verify content before recounting tokens.

    Only natural evaluation and calibration selections are supported. Length-
    targeted selections need new distribution checks when tokenization changes.
    """
    if (
        identity["name"] != tokenizer.model_name
        or identity["revision"] != tokenizer.revision
        or identity["add_special_tokens"] is not False
    ):
        raise ValueError("Target metadata differs from the tokenizer in use")

    expected = {}
    calibration_hashes, evaluation_hashes = set(), set()
    for manifest in manifests.values():
        if manifest["profile"] not in {"natural", "calibration"}:
            raise ValueError(
                "Retokenization requires natural or calibration selections"
            )

        for record in validate_workload_manifest(manifest):
            identifier = record["document_id"]
            if identifier in expected and record != expected[identifier]:
                raise ValueError(f"Conflicting source metadata: {identifier}")

            expected[identifier] = record
            hashes = (
                calibration_hashes
                if manifest["profile"] == "calibration"
                else evaluation_hashes
            )
            hashes.add(record["text_sha256"])

    if not expected:
        raise ValueError("No selected documents to retokenize")

    if calibration_hashes & evaluation_hashes:
        raise ValueError("Calibration and evaluation contain the same source content")

    found = {}
    for document in documents:
        identifier = document.document_id
        if identifier not in expected:
            continue

        if identifier in found:
            raise ValueError(f"Duplicate selected document: {identifier}")

        record = document_metadata(document, tokenizer)
        for field in ("source", "text_sha256", "reference_sha256"):
            if record[field] != expected[identifier][field]:
                raise ValueError(f"Selected source or reference changed: {identifier}")

        if record["source_token_count"] <= 0:
            raise ValueError(f"Selected source has no tokens: {identifier}")

        found[identifier] = record

    missing = sorted(expected.keys() - found.keys())
    if missing:
        raise ValueError(f"Missing selected documents: {missing}")

    rebound = {}
    for name, parent in manifests.items():
        manifest = deepcopy(parent)
        manifest.pop("corpus_index_sha256", None)
        manifest.pop("calibration_manifest_sha256", None)
        manifest["metadata"]["tokenizer"] = deepcopy(identity)
        manifest["documents"] = [
            deepcopy(found[record["document_id"]]) for record in parent["documents"]
        ]
        manifest["statistics"] = workload_statistics(manifest["documents"])
        manifest["retokenization"] = {
            "parent_manifest_fingerprint": fingerprint(parent),
            "source_tokenizer": deepcopy(parent["metadata"]["tokenizer"]),
            "selection_preserved": True,
        }
        validate_workload_manifest(manifest)
        rebound[name] = manifest

    return rebound
