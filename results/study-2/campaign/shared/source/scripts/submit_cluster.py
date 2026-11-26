"""Submit the current source using the configured Python, Java and GPU budget."""

import argparse
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
from urllib.request import urlopen
from zipfile import ZIP_DEFLATED, ZipFile

from spark_llm_summarization.config import load_config
from spark_llm_summarization.execution.environment import check_environment

ROOT = Path(__file__).resolve().parents[1]


def archive_source(package):
    """Bundle executor imports, allowing epoch-dated release sources."""
    with ZipFile(package, "w", ZIP_DEFLATED, strict_timestamps=False) as archive:
        for path in sorted((ROOT / "src/spark_llm_summarization").rglob("*.py")):
            if "__pycache__" not in path.parts:
                archive.write(path, path.relative_to(ROOT / "src"))


def spark_arguments(config, entrypoint, arguments, package):
    import pyspark

    spark = config["spark"]
    settings = {
        "spark.executor.cores": "1",
        "spark.task.cpus": "1",
        "spark.executor.resource.gpu.amount": "1",
        "spark.task.resource.gpu.amount": "1",
        "spark.python.worker.reuse": "true",
        "spark.speculation": "false",
        "spark.task.maxFailures": "1",
        "spark.stage.maxConsecutiveAttempts": "1",
        "spark.dynamicAllocation.enabled": "false",
        "spark.pyspark.python": spark["worker_python"],
        "spark.pyspark.driver.python": sys.executable,
        "spark.driver.host": spark["driver_host"],
        "spark.driver.port": str(spark["driver_port"]),
        "spark.ui.port": str(spark["application_ui_port"]),
        "spark.executorEnv.JAVA_HOME": spark["java_home"],
        "spark.executorEnv.TOKENIZERS_PARALLELISM": "false",
    }

    for name in ("OMP_NUM_THREADS", "MKL_NUM_THREADS", "OPENBLAS_NUM_THREADS"):
        settings[f"spark.executorEnv.{name}"] = str(config["execution"]["cpu_threads"])

    command = [
        str(Path(pyspark.__file__).parent / "bin/spark-submit"),
        "--deploy-mode",
        "client",
        "--master",
        spark["master"],
        "--total-executor-cores",
        str(config["execution"]["gpu_workers"]),
    ]

    for name, value in settings.items():
        command.extend(["--conf", f"{name}={value}"])

    return command + ["--py-files", str(package), str(entrypoint), *arguments]


def check_master(config):
    with urlopen(
        config["spark"]["master_ui"].rstrip("/") + "/json/", timeout=5
    ) as response:
        master = json.load(response)

    hosts = [
        worker["host"].split(".")[0]
        for worker in master.get("workers", [])
        if worker.get("state") == "ALIVE"
    ]

    if len(set(hosts)) < config["execution"]["gpu_workers"]:
        raise RuntimeError(f"Insufficient live workers: {hosts}")

    if set(hosts) - set(config["spark"]["expected_hosts"]):
        raise RuntimeError(f"Unexpected worker pool: {hosts}")

    if master.get("activeapps"):
        raise RuntimeError("The shared Spark cluster already has an active application")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=ROOT / "configs/default.toml")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("entrypoint", nargs="?", default="scripts/cluster_smoke.py")
    parser.add_argument("arguments", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    config = load_config(args.config)
    entrypoint = Path(args.entrypoint)

    if not entrypoint.is_absolute():
        entrypoint = ROOT / entrypoint

    if not entrypoint.is_file():
        parser.error(f"Entry point not found: {entrypoint}")

    arguments = args.arguments

    if entrypoint.resolve() in {
        (ROOT / name).resolve()
        for name in ("scripts/cluster_smoke.py", "scripts/run_pipeline.py")
    }:
        if any(
            value == "--config" or value.startswith("--config=") for value in arguments
        ):
            parser.error("Set --config once on the submission launcher")

        arguments = ["--config", str(args.config.resolve()), *arguments]

    if not args.dry_run:
        if (
            socket.gethostname().split(".")[0]
            != config["spark"]["driver_host"].split(".")[0]
        ):
            parser.error("Submit from the configured driver host")

        report = check_environment(config)

        if report["errors"]:
            parser.error("; ".join(report["errors"]))

        check_master(config)

    with tempfile.TemporaryDirectory(prefix="spark-llm-submit-") as temporary:
        package = Path(temporary) / "spark_llm_summarization.zip"
        archive_source(package)
        command = spark_arguments(config, entrypoint, arguments, package)

        if args.dry_run:
            print(json.dumps({"command": command, "resolved_config": config}, indent=2))

            return

        env = os.environ.copy()
        env.update(
            JAVA_HOME=config["spark"]["java_home"],
            PYSPARK_PYTHON=config["spark"]["worker_python"],
            PYSPARK_DRIVER_PYTHON=sys.executable,
            TOKENIZERS_PARALLELISM="false",
        )
        for name in ("OMP_NUM_THREADS", "MKL_NUM_THREADS", "OPENBLAS_NUM_THREADS"):
            env[name] = str(config["execution"]["cpu_threads"])

        raise SystemExit(subprocess.call(command, cwd=ROOT, env=env))


if __name__ == "__main__":
    main()
