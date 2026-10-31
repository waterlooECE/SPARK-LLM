"""Real complete-document, recursive-merge, persistence and capacity checks."""

import argparse
from dataclasses import asdict
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import time

from spark_llm_summarization.summarization.chunking import chunk_document
from spark_llm_summarization.config import load_config
from spark_llm_summarization.data.govreport import iter_govreport
from spark_llm_summarization.data.workloads import verify_workloads
from spark_llm_summarization.summarization.inference import (
    close_worker_summarizer,
    get_worker_summarizer,
)
from spark_llm_summarization.summarization.merge import build_merge_plan
from spark_llm_summarization.models import TokenizedDocument
from spark_llm_summarization.summarization.workflow import summarize_document


def main():
    """Validate full-source summarization, recursive merges and model ownership.

    Synthetic forced-cap probes remain separate from natural document outputs.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="configs/development-two-gpu.toml")
    parser.add_argument(
        "--manifest", type=Path, required=True, help="Disjoint calibration manifest"
    )
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    if args.output.exists():
        parser.error("Output must be a new file")

    processes = subprocess.check_output(
        ["nvidia-smi", "--query-compute-apps=pid", "--format=csv,noheader"], text=True
    ).strip()

    if processes:
        raise RuntimeError(
            "GPU is already occupied; do not run alongside another GPU job"
        )

    config = load_config(args.config)
    manifest = json.loads(args.manifest.read_text())

    if manifest["profile"] != "calibration":
        raise ValueError(
            "This correctness/capacity diagnostic uses calibration documents only"
        )

    measurements = []
    summarizer = get_worker_summarizer(config, on_measurement=measurements.append)
    report = {
        "success": False,
        "mode": "correctness_and_capacity_not_benchmark",
        "documents": [],
    }
    started = time.monotonic()

    try:
        dataset = config["dataset"]

        if manifest["metadata"]["dataset"] != {
            k: dataset[k] for k in ("name", "config", "split", "revision")
        }:
            raise ValueError("Manifest and configured dataset differ")

        backend = summarizer.formatter.tokenizer

        class TokenCounter:
            def count_tokens(self, text):
                return len(
                    backend.encode(
                        text, add_special_tokens=False, truncation=False, verbose=False
                    )
                )

        inputs = iter_govreport(
            dataset_name=dataset["name"],
            config_name=dataset["config"],
            split=dataset["split"],
            revision=dataset["revision"],
            cache_dir=dataset.get("cache_dir") or None,
        )
        documents = verify_workloads({"calibration": manifest}, inputs, TokenCounter())[
            "calibration"
        ]
        lengths = {
            r["document_id"]: r["source_token_count"] for r in manifest["documents"]
        }
        documents.sort(key=lambda d: (lengths[d.document_id], d.document_id))

        if len(documents) < 2:
            raise ValueError(
                "The persistence check needs at least two calibration reports"
            )

        unicode_text = "q" + "🙂" * 3000
        unicode_ids = tuple(backend.encode(unicode_text, add_special_tokens=False))
        unicode_chunks = chunk_document(
            TokenizedDocument("unicode-boundary", unicode_ids)
        )
        recovered = []
        for chunk in unicode_chunks:
            request = summarizer.formatter.format_tokens(chunk.token_ids, stage="chunk")
            prefix, suffix = summarizer.formatter.wrappers["chunk"]
            recovered.extend(
                request[len(prefix) : len(request) - len(suffix)]
                if suffix
                else request[len(prefix) :]
            )

        if tuple(recovered) != unicode_ids:
            raise AssertionError("Prompt construction changed source token IDs")

        report["unicode_source_token_coverage"] = True
        report["request_budget"] = summarizer.formatter.description()

        if summarizer.model_load_count != 0:
            raise AssertionError("CPU planning unexpectedly loaded a model")

        execution = None
        for index, document in enumerate(documents[:2]):
            tokens = tuple(
                backend.encode(
                    document.text,
                    add_special_tokens=False,
                    truncation=False,
                    verbose=False,
                )
            )
            tokenized = TokenizedDocument(document.document_id, tokens)
            chunks = chunk_document(
                tokenized, max_source_tokens=config["chunking"]["max_source_tokens"]
            )

            if tuple(t for c in chunks for t in c.token_ids) != tokens:
                raise AssertionError("Source chunk coverage failed")

            fan_in = summarizer.merge_fan_in if index == 0 else 2
            plan = build_merge_plan(
                document.document_id,
                len(chunks),
                fan_in=fan_in,
                max_summary_tokens=summarizer.max_new_tokens,
            )
            before = len(measurements)
            execution = summarize_document(
                tokenized,
                summarizer,
                max_source_tokens=config["chunking"]["max_source_tokens"],
                plan=plan,
            )

            if len(measurements) - before != len(chunks) + len(plan.nodes):
                raise AssertionError("Required LLM calls were skipped or duplicated")

            if (
                not execution.summary.summary.strip()
                or execution.summary.document_id != document.document_id
            ):
                raise AssertionError("Missing or misidentified final summary")

            if index == 1 and not any(
                p.startswith("merge:")
                for node in plan.nodes
                for p in node.predecessor_ids
            ):
                raise AssertionError(
                    "Calibration document did not exercise recursive merging"
                )

            report["documents"].append(
                {
                    "document_id": document.document_id,
                    "source_tokens": len(tokens),
                    "chunk_count": len(chunks),
                    "merge_calls": len(plan.nodes),
                    "plan": asdict(plan),
                    "final_summary": execution.summary.summary,
                    "model_identity": summarizer.identity(),
                }
            )

            if (
                get_worker_summarizer(config, on_measurement=measurements.append)
                is not summarizer
            ):
                raise AssertionError("Process factory created another summarizer")

        if summarizer.model_load_count != 1:
            raise AssertionError(
                "Model was reloaded between chunks, documents or merge work"
            )

        child = """from spark_llm_summarization.summarization.inference import QwenSummarizer
s=QwenSummarizer()
try:
 s._ensure_model()
except RuntimeError as exc:
 if 'project model owner' not in str(exc): raise
 print('MODEL_OWNER_REJECTION_OK')
else:
 s.close()
 raise RuntimeError('Competing replica was allowed')
"""
        ownership = subprocess.run(
            [sys.executable, "-c", child], capture_output=True, text=True, timeout=60
        )

        if ownership.returncode or "MODEL_OWNER_REJECTION_OK" not in ownership.stdout:
            raise AssertionError(
                f"Model ownership check failed: {ownership.stdout} {ownership.stderr}"
            )

        report["competing_process_rejected"] = True

        seed = execution.chunk_summaries[0].token_ids
        limit = config["merge"]["max_source_tokens"]
        capacity_ids = (seed * (limit // len(seed) + 1))[:limit]
        summarizer._generate_payload(
            capacity_ids, stage="merge", force_output_limit=True
        )
        capacity = measurements[-1]

        if capacity.generated_tokens != config["generation"]["max_new_tokens"]:
            raise AssertionError(
                "Capacity check did not exercise the full output budget"
            )

        import torch

        report["capacity"] = {
            "synthetic_stress_only": True,
            "forced_output_limit": True,
            "source_payload_tokens": limit,
            **asdict(capacity),
            "peak_allocated_bytes": torch.cuda.max_memory_allocated(),
            "peak_reserved_bytes": torch.cuda.max_memory_reserved(),
        }
        report["model_dtype"] = str(summarizer._model.dtype)

        if summarizer._model.dtype != torch.float16:
            raise AssertionError("Model did not use FP16")

        report["model_identity"] = summarizer.identity()
        report["measurements"] = [asdict(m) for m in measurements]
        report["manifest_sha256"] = hashlib.sha256(
            args.manifest.read_bytes()
        ).hexdigest()
        report["config_sha256"] = hashlib.sha256(
            Path(args.config).read_bytes()
        ).hexdigest()
        report["success"] = True
    except Exception as exc:
        report["error"] = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        report["diagnostic_seconds"] = time.monotonic() - started
        close_worker_summarizer()
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with args.output.open("x") as stream:
            stream.write(json.dumps(report, indent=2) + "\n")

    print(
        json.dumps(
            {
                "success": True,
                "documents": len(report["documents"]),
                "calls": len(measurements),
                "model_load_count": report["model_identity"]["model_load_count"],
            }
        )
    )
    print("DOCUMENT_WORKFLOW_CHECK_OK")


if __name__ == "__main__":
    main()
