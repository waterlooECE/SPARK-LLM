"""Check real model reuse across an idle chunk-to-merge barrier, outside benchmarks."""

import argparse
from collections import defaultdict
import hashlib
from importlib.resources import files
from pathlib import Path
import time
from unittest.mock import patch

from pyspark import RDD, SparkConf, SparkContext

from spark_llm_summarization.artifacts import write_json
from spark_llm_summarization.config import load_config
from spark_llm_summarization.data.tokenization import QwenTokenizer
from spark_llm_summarization.execution.chunks import execute_independent
from spark_llm_summarization.execution.spark import initialize_worker_pool
from spark_llm_summarization.models import TokenizedDocument
from spark_llm_summarization.partitioning.planning import plan_assignments
from spark_llm_summarization.summarization.merge import build_merge_plan
from spark_llm_summarization.summarization.prompting import formatter_from_config


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--idle-seconds", type=int, default=85)
    args = parser.parse_args()
    config = load_config(args.config)
    if (
        config["execution"]["partitions"] != 12
        or config["execution"]["gpu_workers"] != 3
    ):
        raise ValueError(
            "This regression check requires twelve partitions and three GPUs"
        )

    if args.idle_seconds < 80:
        raise ValueError("The check must exceed Spark's one-minute idle timeout")

    args.output.mkdir(parents=True, exist_ok=False)
    tokenizer = QwenTokenizer(
        model_name=config["model"]["name"],
        revision=config["model"]["revision"],
        cache_dir=config["cache"]["model_dir"] or None,
    )
    formatter = formatter_from_config(config, tokenizer=tokenizer.backend)
    size = config["chunking"]["max_source_tokens"]
    tokens = tokenizer.tokenize_text(
        "The agency inspected its records and completed the scheduled maintenance. "
        "The report describes inspection findings, costs and outstanding actions. "
    )
    source = (tokens * (4 * size // len(tokens) + 1))[: 4 * size]
    documents = tuple(
        TokenizedDocument(f"synthetic-retention-{index}", source) for index in range(3)
    )
    plans = {
        document.document_id: build_merge_plan(
            document.document_id,
            4,
            fan_in=formatter.merge_fan_in,
            max_summary_tokens=config["generation"]["max_new_tokens"],
        )
        for document in documents
    }
    assignments, artifact = plan_assignments(documents, config)
    write_json(args.output / "resolved-config.json", config)
    write_json(args.output / "assignments.json", artifact)
    report = dict(
        success=False,
        mode="development_correctness_not_benchmark",
        idle_seconds=args.idle_seconds,
        execution_source_sha256=hashlib.sha256(
            files("spark_llm_summarization.execution")
            .joinpath("chunks.py")
            .read_bytes()
        ).hexdigest(),
    )
    spark = SparkConf().setAppName("spark-llm-independent-retention-correctness")
    spark.set("spark.scheduler.barrier.maxConcurrentTasksCheck.maxFailures", "1")
    spark.set("spark.barrier.sync.timeout", "120s")
    context = SparkContext.getOrCreate(conf=spark)
    original_collect = RDD.collect
    idle_barriers = []

    def collect_with_idle_barrier(rdd):
        rows = original_collect(rdd)
        if rows and all(getattr(row, "phase", None) == "chunks" for row in rows):
            idle_barriers.append(time.monotonic())
            time.sleep(args.idle_seconds)

        return rows

    try:
        pool = initialize_worker_pool(context, config)
        write_json(args.output / "worker-pool.json", pool)
        with patch.object(RDD, "collect", collect_with_idle_barrier):
            chunks, merges = execute_independent(
                context, documents, assignments, plans, config, pool
            )

        write_json(args.output / "chunk-results.json", chunks)
        write_json(args.output / "merge-results.json", merges)
        if len(idle_barriers) != 1:
            raise AssertionError(
                "The chunk-to-merge idle barrier was not exercised once"
            )

        observations = defaultdict(list)
        for row in (*chunks, *merges):
            if row.model_identity is not None:
                observations[row.task["host"]].append(
                    dict(
                        phase=row.phase,
                        pid=row.task["pid"],
                        model_instance_id=row.model_identity["model_instance_id"],
                        model_load_count=row.model_identity["model_load_count"],
                    )
                )

        expected_hosts = {row["task"]["host"] for row in pool["replicas"]}
        if set(observations) != expected_hosts or any(
            {row["phase"] for row in rows} != {"chunks", "merges"}
            or len({row["pid"] for row in rows}) != 1
            or len({row["model_instance_id"] for row in rows}) != 1
            or any(row["model_load_count"] != 1 for row in rows)
            for rows in observations.values()
        ):
            raise AssertionError(
                "A GPU lost its initialized model across the idle barrier"
            )

        report.update(
            success=True,
            observations=dict(observations),
            source_chunks=sum(len(row.chunk_summaries) for row in chunks),
            final_documents=sum(len(row.executions) for row in merges),
            merge_calls=sum(len(row.measurements) for row in merges),
        )
        if report["source_chunks"] != 12 or report["final_documents"] != 3:
            raise AssertionError("The check omitted source or final work")

        if report["merge_calls"] < 3:
            raise AssertionError("The check omitted real merge inference")
    except Exception as error:
        report.update(success=False, error=f"{type(error).__name__}: {error}")
        raise
    finally:
        context.stop()
        write_json(args.output / "validation.json", report)

    print("INDEPENDENT_RETENTION_CHECK_OK", flush=True)


if __name__ == "__main__":
    main()
