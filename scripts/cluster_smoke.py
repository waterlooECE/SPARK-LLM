"""Validate submission of the current project checkout to the shared GPU Spark cluster."""

from __future__ import annotations

import socket
import time

from pyspark import SparkContext, TaskContext


EXPECTED_HOSTS = {"ecetesla1", "ecetesla2", "ecetesla4"}


def probe_partition(rows):
    # Import project code on the executor.
    from spark_llm_summarization.models import Document

    list(rows)

    context = TaskContext.get()
    if context is None:
        raise RuntimeError("Spark TaskContext is unavailable")

    gpu = context.resources().get("gpu")
    gpu_addresses = tuple(gpu.addresses) if gpu is not None else ()

    contract_probe = Document(
        document_id="cluster-smoke",
        source="GAO",
        text="probe",
        reference_summary="probe",
    )

    # Keep the three GPU tasks concurrent.
    time.sleep(3)

    yield {
        "host": socket.gethostname().split(".")[0],
        "gpu_addresses": gpu_addresses,
        "contract_document_id": contract_probe.document_id,
    }


def main() -> None:
    sc = SparkContext.getOrCreate()
    try:
        results = (
            sc.parallelize(range(3), 3)
            .mapPartitions(probe_partition)
            .collect()
        )
    finally:
        sc.stop()

    print("=== SHARED CLUSTER SMOKE ===")
    for result in sorted(results, key=lambda item: item["host"]):
        print(result)

    hosts = {result["host"] for result in results}

    if hosts != EXPECTED_HOSTS:
        raise RuntimeError(
            f"Expected workers {sorted(EXPECTED_HOSTS)}, got {sorted(hosts)}"
        )

    if any(not result["gpu_addresses"] for result in results):
        raise RuntimeError("At least one Spark task did not receive a GPU resource")

    if any(
        result["contract_document_id"] != "cluster-smoke"
        for result in results
    ):
        raise RuntimeError("Project package contract probe failed")

    print("SHARED_CLUSTER_SMOKE_OK")


if __name__ == "__main__":
    main()
