"""Check allocated workers, exact runtimes, CUDA, and optionally real Qwen."""

import argparse
from functools import partial
import json
from pathlib import Path

from pyspark import BarrierTaskContext, SparkConf, SparkContext

from spark_llm_summarization.config import load_config


def probe_partition(rows, *, config, model_smoke):
    """Synchronize selected tasks before checking concurrent GPU execution."""
    from spark_llm_summarization.models import Document
    from spark_llm_summarization.execution.environment import (
        check_cuda,
        check_environment,
        check_model,
    )

    list(rows)
    context = BarrierTaskContext.get()
    gpu = context.resources().get("gpu")
    addresses = list(gpu.addresses) if gpu else []
    result = check_environment(config, gpu=True)
    result["spark_gpu_addresses"] = addresses
    document = Document("cluster-smoke", "GAO", "probe", "probe")
    result["contract_document_id"] = document.document_id

    if len(addresses) != 1:
        result["errors"].append(f"Expected one assigned GPU: {addresses}")
    elif addresses[0].startswith("GPU-") and addresses[0] != result.get("gpu_uuid"):
        result["errors"].append("Spark GPU assignment differs from the physical GPU")

    context.barrier()

    if not result["errors"]:
        try:
            result.update(check_cuda(config))

            if model_smoke:
                result["inference"] = check_model(config, on_ready=context.barrier)
        except Exception as exc:
            result["errors"].append(f"{type(exc).__name__}: {exc}")

    result["success"] = not result["errors"]
    yield result


def validate_results(results, config):
    count = config["execution"]["gpu_workers"]
    hosts = {result["host"] for result in results}

    if len(results) != count or len(hosts) != count:
        raise RuntimeError(
            f"Expected {count} distinct GPU workers, got {sorted(hosts)}"
        )

    if not hosts <= set(config["spark"]["expected_hosts"]):
        raise RuntimeError(f"Unexpected hosts: {sorted(hosts)}")

    if any(not result["success"] for result in results):
        raise RuntimeError(
            "Worker runtime/CUDA/inference check failed; inspect the report"
        )

    if (
        any(not result.get("gpu_uuid") for result in results)
        or len({result["gpu_uuid"] for result in results}) != count
    ):
        raise RuntimeError("GPU identities are missing or duplicated")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="configs/default.toml")
    parser.add_argument("--model-smoke", action="store_true")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    config = load_config(args.config)
    spark = SparkConf().setAppName("shared-cluster-runtime-smoke")
    spark.set("spark.scheduler.barrier.maxConcurrentTasksCheck.maxFailures", "1")
    spark.set("spark.barrier.sync.timeout", "60s")
    context = SparkContext.getOrCreate(conf=spark)
    count = config["execution"]["gpu_workers"]

    try:
        results = (
            context.parallelize(range(count), count)
            .barrier()
            .mapPartitions(
                partial(probe_partition, config=config, model_smoke=args.model_smoke)
            )
            .collect()
        )
    finally:
        context.stop()

    report = {
        "resolved_config": config,
        "workers": sorted(results, key=lambda x: x["host"]),
    }
    rendered = json.dumps(report, indent=2) + "\n"
    print(rendered, end="")

    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with args.output.open("x") as stream:
            stream.write(rendered)

    validate_results(results, config)
    print(
        "SHARED_CLUSTER_MODEL_SMOKE_OK"
        if args.model_smoke
        else "SHARED_CLUSTER_SMOKE_OK"
    )


if __name__ == "__main__":
    main()
