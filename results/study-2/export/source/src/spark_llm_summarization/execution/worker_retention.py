"""Build an opt-in, application-scoped worker-lifetime repair for Spark 4.0.1."""

import argparse
import hashlib
from importlib import metadata
import json
import os
from pathlib import Path
import subprocess
import tempfile
from zipfile import ZipFile


def build_worker_retention(output: Path, java_home: Path) -> dict:
    """Keep the installed Spark distribution and frozen campaign source unchanged."""
    import pyspark

    if metadata.version("pyspark") != "4.0.1":
        raise ValueError("Worker retention requires the pinned PySpark 4.0.1 runtime")

    output = Path(output).resolve()
    output.mkdir(parents=True, exist_ok=False)
    spark = Path(pyspark.__file__).resolve().parent
    source = Path(__file__).with_name("java") / "PythonWorkerRetentionPlugin.java"
    javac = Path(java_home) / "bin/javac"
    version = subprocess.check_output([str(javac), "-version"], text=True).strip()
    if not version.startswith("javac 21."):
        raise ValueError("Build the repair with the configured Java 21 compiler")

    archive = output / "python-worker-retention.jar"
    with tempfile.TemporaryDirectory(prefix="worker-retention-") as temporary:
        classes = Path(temporary) / "classes"
        classes.mkdir()
        subprocess.run(
            [
                str(javac),
                "--release",
                "17",
                "-proc:none",
                "-cp",
                str(spark / "jars/*"),
                "-d",
                str(classes),
                str(source),
            ],
            check=True,
        )
        with ZipFile(archive, "x") as stream:
            for path in sorted(classes.rglob("*.class")):
                stream.write(path, path.relative_to(classes))

    record = dict(
        spark_version="4.0.1",
        compiler=version,
        source_sha256=hashlib.sha256(source.read_bytes()).hexdigest(),
        jar_sha256=hashlib.sha256(archive.read_bytes()).hexdigest(),
        spark_core_sha256=hashlib.sha256(
            next((spark / "jars").glob("spark-core_*-4.0.1.jar")).read_bytes()
        ).hexdigest(),
        retained_idle_seconds=86400,
        lifetime="Application only; workers still exit with their executor",
    )
    (output / "build.json").write_text(json.dumps(record, indent=2) + "\n")
    return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--java-home", type=Path, default=os.environ.get("JAVA_HOME"))
    args = parser.parse_args()
    if args.java_home is None:
        parser.error("Set --java-home to the configured Java 21 runtime")

    print(json.dumps(build_worker_retention(args.output, args.java_home), indent=2))


if __name__ == "__main__":
    main()
