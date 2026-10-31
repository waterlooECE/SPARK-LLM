"""Complete document-owned Spark execution and reproducible input/placement I/O."""

from __future__ import annotations

import argparse
import hashlib
from importlib import metadata
from importlib.resources import files
import json
from pathlib import Path
import time
import traceback
import sys
from contextlib import contextmanager

from spark_llm_summarization.artifacts import write_json
from spark_llm_summarization.config import load_config
from spark_llm_summarization.data.govreport import iter_raw_files, resolve_raw_files
from spark_llm_summarization.data.workloads import verify_workloads
from spark_llm_summarization.summarization.merge import build_merge_plan
from spark_llm_summarization.models import TokenizedDocument
from spark_llm_summarization.partitioning.planning import plan_assignments
from spark_llm_summarization.partitioning.cost_model import validate_cost_hardware
from spark_llm_summarization.summarization.prompting import formatter_from_config
from spark_llm_summarization.execution.documents import execute_documents
from spark_llm_summarization.execution.spark import initialize_worker_pool
from spark_llm_summarization.data.tokenization import QwenTokenizer
from spark_llm_summarization.measurement.traces import (
    EventTrace,
    SamplingLease,
    create_session,
    stop_gpu_sampling,
    validate_call_traces,
)
from spark_llm_summarization.measurement.quality import select_review_documents


def save_source_snapshot(output):
    """Retain the actual imported package, including when loaded from Spark's ZIP."""
    destination = Path(output) / "source"
    hashes = {}

    def save(relative, data):
        target = destination / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
        hashes[str(relative)] = hashlib.sha256(data).hexdigest()

    def visit(resource, relative):
        for child in resource.iterdir():
            if child.is_dir() and child.name != "__pycache__":
                visit(child, relative / child.name)
            elif child.name.endswith(".py"):
                save(relative / child.name, child.read_bytes())

    visit(files("spark_llm_summarization"), Path("src/spark_llm_summarization"))
    root = Path(sys.argv[0]).resolve().parent.parent

    for relative in (
        "pyproject.toml",
        "uv.lock",
        ".python-version",
        "scripts/analyze_run.py",
    ):
        path = root / relative
        if path.is_file():
            save(Path(relative), path.read_bytes())

    write_json(Path(output) / "source-hashes.json", hashes)


def prepare_workload(config, manifest, *, timings=None):
    """Verify unchanged source records, tokenize once and build fixed merge plans."""
    timings = timings if timings is not None else {}
    started = time.monotonic_ns()
    expected_dataset = {
        key: config["dataset"][key] for key in ("name", "config", "split", "revision")
    }
    identity = manifest["metadata"]["tokenizer"]
    if manifest["metadata"]["dataset"] != expected_dataset or (
        identity["name"],
        identity["revision"],
    ) != (config["model"]["name"], config["model"]["revision"]):
        raise ValueError("Input manifest and configured dataset/tokenizer differ")

    for name, version in identity["packages"].items():
        if (
            metadata.version(name) != version
            or config["runtime"]["packages"][name] != version
        ):
            raise ValueError(f"Tokenizer package differs from the frozen input: {name}")

    dataset = config["dataset"]
    paths = resolve_raw_files(
        dataset_name=dataset["name"],
        split=dataset["split"],
        revision=dataset["revision"],
        cache_dir=dataset.get("cache_dir") or None,
    )
    suffix = "valid" if dataset["split"] == "validation" else dataset["split"]

    for source, path in paths.items():
        expected = manifest["metadata"]["raw_files"][
            f"data/{source.lower()}_{suffix}.jsonl"
        ]
        with path.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        if (
            digest != expected["sha256"]
            or path.stat().st_size != expected["size_bytes"]
        ):
            raise ValueError("Raw input checksum differs from the manifest")

    timings["raw_resolution_and_checksums_seconds"] = (
        time.monotonic_ns() - started
    ) / 1e9
    started = time.monotonic_ns()
    tokenizer = QwenTokenizer(
        model_name=identity["name"],
        revision=identity["revision"],
        cache_dir=config["cache"]["model_dir"] or None,
    )
    tokenizer.backend
    timings["tokenizer_initialization_seconds"] = (time.monotonic_ns() - started) / 1e9
    timings["source_tokenization_seconds"] = 0.0
    timings["raw_read_and_canonicalization_seconds"] = 0.0
    tokenized_by_text = {}

    class PreparingCounter:
        def count_tokens(self, text):
            started = time.monotonic_ns()
            tokenized_by_text[text] = tokenizer.tokenize_text(text)
            timings["source_tokenization_seconds"] += (
                time.monotonic_ns() - started
            ) / 1e9
            return len(tokenized_by_text[text])

    def measured_raw():
        iterator = iter(iter_raw_files(paths))
        while True:
            started = time.monotonic_ns()
            try:
                document = next(iterator)
            except StopIteration:
                return
            timings["raw_read_and_canonicalization_seconds"] += (
                time.monotonic_ns() - started
            ) / 1e9
            yield document

    started = time.monotonic_ns()
    documents = verify_workloads(
        {"input": manifest}, measured_raw(), PreparingCounter()
    )["input"]
    timings["selection_and_verification_other_seconds"] = max(
        0,
        (time.monotonic_ns() - started) / 1e9
        - timings["source_tokenization_seconds"]
        - timings["raw_read_and_canonicalization_seconds"],
    )
    started = time.monotonic_ns()
    tokenized = tuple(
        TokenizedDocument(d.document_id, tokenized_by_text[d.text]) for d in documents
    )
    formatter = formatter_from_config(config, tokenizer=tokenizer.backend)
    size = config["chunking"]["max_source_tokens"]
    plans = {
        d.document_id: build_merge_plan(
            d.document_id,
            (d.token_count + size - 1) // size,
            fan_in=formatter.merge_fan_in,
            max_summary_tokens=config["generation"]["max_new_tokens"],
        )
        for d in tokenized
    }
    timings["chunk_and_merge_planning_seconds"] = (time.monotonic_ns() - started) / 1e9

    return tuple(documents), tokenized, plans


def run_pipeline() -> None:
    """Execute and accept one complete timed Spark summarization job.

    Select the shared master before context initialization. Native event logs
    close at Spark shutdown; offline analysis and quality scoring follow the
    complete-job clock.
    """
    from pyspark import SparkConf, SparkContext

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="configs/default.toml")
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--assignments",
        type=Path,
        help="Replay saved placement for development correctness checks only",
    )
    parser.add_argument(
        "--expected-assignments",
        type=Path,
        help="Recompute and time placement, then verify frozen membership",
    )
    parser.add_argument(
        "--run-purpose",
        choices=("development_correctness", "calibration", "benchmark"),
        default="development_correctness",
    )
    args = parser.parse_args()
    if args.assignments and args.expected_assignments:
        parser.error(
            "Choose assignment replay or timed recomputation with an expected assignment"
        )
    if args.assignments and args.run_purpose != "development_correctness":
        parser.error(
            "--assignments skips placement computation; use --expected-assignments for calibration or benchmark runs"
        )
    started = time.monotonic_ns()
    started_wall = time.time_ns()
    config = load_config(args.config)
    configured_at = time.monotonic_ns()
    args.output.mkdir(parents=True, exist_ok=False)
    session = create_session(
        args.output,
        sample_interval_seconds=config["instrumentation"][
            "gpu_sample_interval_seconds"
        ],
    )
    trace = EventTrace(session, scope="driver")
    phases = {
        "configuration_loading": dict(
            start_monotonic_ns=started,
            finish_monotonic_ns=configured_at,
            seconds=(configured_at - started) / 1e9,
        )
    }

    @contextmanager
    def phase(name):
        beginning = trace.emit("phase_started", phase=name)
        try:
            yield
        finally:
            ending = trace.emit("phase_finished", phase=name)
            phases[name] = dict(
                start_monotonic_ns=beginning,
                finish_monotonic_ns=ending,
                seconds=(ending - beginning) / 1e9,
            )

    context = None
    sampling_stopped = False
    sampling_lease = SamplingLease(session)

    try:
        if metadata.version("rouge-score") != "0.1.2":
            raise ValueError(
                "Install the frozen evaluation extra before submitting the pipeline"
            )

        manifest_bytes = args.manifest.read_bytes()
        manifest = json.loads(manifest_bytes)
        write_json(args.output / "resolved-config.json", config)
        write_json(args.output / "input-manifest.json", manifest)
        save_source_snapshot(args.output)
        preparation = {}

        with phase("corpus_preparation"):
            documents, tokenized, plans = prepare_workload(
                config, manifest, timings=preparation
            )

        phases["corpus_preparation"]["components_seconds"] = preparation
        saved = json.loads(args.assignments.read_text()) if args.assignments else None
        placement_timings = {}

        with phase("partition_assignment"):
            assignments, placement = plan_assignments(
                tokenized,
                config,
                saved=saved,
                timings=placement_timings,
                manifest=manifest,
                plans=plans,
                purpose=args.run_purpose,
            )
            if args.expected_assignments and placement != json.loads(
                args.expected_assignments.read_text()
            ):
                raise ValueError(
                    "Computed placement differs from the frozen expected assignments"
                )

        phases["partition_assignment"]["components_seconds"] = placement_timings
        write_json(args.output / "assignments.json", placement)
        write_json(args.output / "plans.json", plans)
        write_json(args.output / "corpus.json", documents)
        write_json(
            args.output / "review-selection.json",
            dict(
                seed=config["quality"]["review_seed"],
                requested_sample_size=config["quality"]["review_sample_size"],
                document_ids=select_review_documents(
                    [d.document_id for d in tokenized],
                    count=config["quality"]["review_sample_size"],
                    seed=config["quality"]["review_seed"],
                ),
            ),
        )

        spark = (
            SparkConf()
            .setAppName("spark-llm-document-pipeline")
            .setMaster(config["spark"]["master"])
        )
        spark.set("spark.scheduler.barrier.maxConcurrentTasksCheck.maxFailures", "1")
        spark.set("spark.barrier.sync.timeout", "120s")
        spark.set("spark.eventLog.enabled", "true")
        spark.set(
            "spark.eventLog.dir", (Path(session["directory"]) / "spark-events").as_uri()
        )
        spark.set("spark.eventLog.compress", "false")
        spark.set("spark.eventLog.rolling.enabled", "false")

        with phase("spark_context_startup"):
            context = SparkContext.getOrCreate(conf=spark)

        with phase("allocation_model_initialization_and_warmup"):
            pool = initialize_worker_pool(context, config, trace_session=session)
            if config["execution"]["partition_policy"] == "estimated_compute":
                validate_cost_hardware(config["compute_cost"]["model"], pool)

        write_json(args.output / "worker-pool.json", pool)

        with phase("spark_repartition_and_document_execution"):
            chunk_results = ()
            if (
                config["execution"].get("scheduling_mode", "document_owned")
                == "independent_chunks"
            ):
                from spark_llm_summarization.execution.chunks import (
                    execute_independent,
                    chunk_layout,
                )

                write_json(
                    args.output / "chunk-layout.json",
                    [
                        dict(
                            partition_id=p,
                            document_id=c.document_id,
                            chunk_id=c.chunk_id,
                            source_token_count=c.token_count,
                        )
                        for p, c in chunk_layout(tokenized, config)
                    ],
                )
                chunk_results, results = execute_independent(
                    context,
                    tokenized,
                    assignments,
                    plans,
                    config,
                    pool,
                    trace_session=session,
                )
            else:
                results = execute_documents(
                    context,
                    tokenized,
                    assignments,
                    plans,
                    config,
                    pool,
                    trace_session=session,
                )

        with phase("write_outputs"):
            write_json(
                args.output / "partition-results.json", (*chunk_results, *results)
            )
            by_id = {
                execution.summary.document_id: execution.summary
                for row in results
                for execution in row.executions
            }
            ordered = [by_id[document.document_id] for document in tokenized]
            write_json(args.output / "summaries.json", ordered)

        with phase("flush_and_verify_traces"):
            sampling_lease.close()
            events = stop_gpu_sampling(session, pool["replicas"])
            sampling_stopped = True
            validate_call_traces(
                events,
                plans,
                source_token_counts={d.document_id: d.token_count for d in tokenized},
                chunk_source_tokens=config["chunking"]["max_source_tokens"],
                distributed=bool(chunk_results),
            )

        write_json(
            args.output / "accepted.json",
            {
                "success": True,
                "mode": args.run_purpose,
                "document_count": len(ordered),
                "source_tokens": sum(d.token_count for d in tokenized),
                "manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
                "complete_job_timing": "timing.json (clock stops after writing this acceptance record)",
                "summaries": {
                    s.document_id: hashlib.sha256(s.summary.encode()).hexdigest()
                    for s in ordered
                },
            },
        )
        finished = time.monotonic_ns()
        write_json(
            args.output / "timing.json",
            dict(
                start_monotonic_ns=started,
                finish_monotonic_ns=finished,
                start_wall_time_ns=started_wall,
                finish_wall_time_ns=time.time_ns(),
                complete_job_seconds=(finished - started) / 1e9,
                includes_configuration_loading=True,
                phases=phases,
            ),
        )
    except Exception as exc:
        write_json(
            args.output / "failure.json",
            {
                "success": False,
                "error": str(exc),
                "elapsed_seconds_to_failure": (time.monotonic_ns() - started) / 1e9,
                "phases": phases,
                "traceback": traceback.format_exc(),
            },
        )
        raise
    finally:
        sampling_lease.close()
        failure = sys.exception()
        try:
            if not sampling_stopped:
                stop_gpu_sampling(session)
        except Exception as exc:
            if failure is None:
                failure = exc
                raise
            failure.add_note(f"GPU sampler cleanup also failed: {exc}")
        finally:
            try:
                if context is not None:
                    context.stop()
            except Exception as exc:
                if failure is None:
                    raise
                failure.add_note(f"Spark shutdown also failed: {exc}")

    try:
        from spark_llm_summarization.measurement.metrics import analyze_run
        from spark_llm_summarization.measurement.quality import evaluate_run

        analyze_run(args.output)
        evaluate_run(args.output)
        write_json(args.output / "analysis-complete.json", dict(success=True))
    except Exception as exc:
        write_json(
            args.output / "analysis-failure.json",
            dict(error=str(exc), traceback=traceback.format_exc()),
        )
        raise

    print(
        f"SPARK_DOCUMENT_PIPELINE_OK documents={len(ordered)} partitions={len(results)}"
    )
