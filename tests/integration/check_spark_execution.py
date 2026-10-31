"""Both policies, exact K membership and GPU model reuse across Spark stages."""

import argparse
from collections import defaultdict
from copy import deepcopy
from dataclasses import asdict
import json
from pathlib import Path

from pyspark import SparkConf, SparkContext

from spark_llm_summarization.config import load_config
from spark_llm_summarization.partitioning.planning import plan_assignments
from spark_llm_summarization.execution.pipeline import prepare_workload
from spark_llm_summarization.artifacts import write_json
from spark_llm_summarization.execution.documents import execute_documents
from spark_llm_summarization.execution.spark import initialize_worker_pool


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    config = load_config(args.config)
    if config["execution"]["partitions"] <= config["execution"]["gpu_workers"]:
        raise ValueError(
            "This lifetime check requires more partitions than GPU workers"
        )

    args.output.mkdir(parents=True, exist_ok=False)
    manifest = json.loads(args.manifest.read_text())
    _, tokenized, plans = prepare_workload(config, manifest)
    spark = SparkConf().setAppName("spark-llm-execution-correctness")
    spark.set("spark.scheduler.barrier.maxConcurrentTasksCheck.maxFailures", "1")
    spark.set("spark.barrier.sync.timeout", "120s")
    context = SparkContext.getOrCreate(conf=spark)
    observations = defaultdict(list)
    report = {
        "success": False,
        "mode": "development_correctness_not_benchmark",
        "policies": {},
    }

    try:
        pool = initialize_worker_pool(context, config)
        write_json(args.output / "worker-pool.json", pool)
        for policy in ("equal_count", "token_balanced"):
            treatment = deepcopy(config)
            treatment["execution"]["partition_policy"] = policy
            assignments, artifact = plan_assignments(tokenized, treatment)
            results = execute_documents(
                context, tokenized, assignments, plans, treatment, pool
            )
            destination = args.output / policy
            destination.mkdir()
            write_json(destination / "assignments.json", artifact)
            write_json(destination / "partition-results.json", results)
            for row in results:
                if row.document_ids:
                    observations[row.task["host"]].append(
                        {
                            "stage_id": row.task["stage_id"],
                            "partition_id": row.partition_id,
                            "pid": row.task["pid"],
                            "model_instance_id": row.model_identity[
                                "model_instance_id"
                            ],
                            "model_load_count": row.model_identity["model_load_count"],
                        }
                    )
            report["policies"][policy] = {
                "documents": sum(len(row.executions) for row in results),
                "partitions": len(results),
                "nonempty_partitions": sum(bool(row.document_ids) for row in results),
                "calls": sum(len(row.measurements) for row in results),
                "final_ids": sorted(
                    e.summary.document_id for r in results for e in r.executions
                ),
            }
        if set(observations) != {row["task"]["host"] for row in pool["replicas"]}:
            raise AssertionError("Not every allocated GPU processed complete documents")
        for host, rows in observations.items():
            if (
                len(rows) < 2
                or len({r["stage_id"] for r in rows}) < 2
                or len({r["pid"] for r in rows}) != 1
                or len({r["model_instance_id"] for r in rows}) != 1
                or any(r["model_load_count"] != 1 for r in rows)
            ):
                raise AssertionError(
                    f"Model persistence across successive tasks/stages failed: {host}"
                )
        report["worker_observations"] = dict(observations)
        report["success"] = True
    except Exception as exc:
        report["error"] = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        context.stop()
        write_json(args.output / "validation.json", report)

    print(json.dumps(report, indent=2))
    print("SPARK_EXECUTION_CHECK_OK")


if __name__ == "__main__":
    main()
