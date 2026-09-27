#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"

MASTER_URL="${SPARK_MASTER_URL:-spark://ecetesla1.uwaterloo.ca:17377}"
MASTER_HOST="${SPARK_MASTER_HOST:-ecetesla1.uwaterloo.ca}"
MASTER_PORT="${SPARK_MASTER_PORT:-17377}"

DRIVER_HOST="${SPARK_DRIVER_HOST:-ecetesla1.uwaterloo.ca}"
DRIVER_PORT="${SPARK_DRIVER_PORT:-17379}"
APP_UI_PORT="${SPARK_UI_PORT:-17384}"

# Shared worker Python runtime.
WORKER_PYTHON="${SPARK_WORKER_PYTHON:-/tmp/itiapkin/spark-llm/venv/bin/python}"

PYTHON_BIN="${PYTHON_BIN:-python3}"

if [[ "$(hostname -s)" != "ecetesla1" ]]; then
    echo "Run cluster submissions from ecetesla1." >&2
    exit 1
fi

"$PYTHON_BIN" - <<'PY'
import pyspark

if pyspark.__version__ != "4.0.1":
    raise SystemExit(
        f"Expected PySpark 4.0.1 in the driver environment, got {pyspark.__version__}"
    )
PY

"$PYTHON_BIN" - "$MASTER_HOST" "$MASTER_PORT" <<'PY'
import socket
import sys

host = sys.argv[1]
port = int(sys.argv[2])

try:
    with socket.create_connection((host, port), timeout=3):
        pass
except OSError as exc:
    raise SystemExit(f"Spark master is unavailable at {host}:{port}: {exc}")
PY

if [[ $# -gt 0 ]]; then
    ENTRYPOINT="$1"
    shift
else
    ENTRYPOINT="$ROOT/scripts/cluster_smoke.py"
fi

if [[ "$ENTRYPOINT" != /* ]]; then
    ENTRYPOINT="$ROOT/$ENTRYPOINT"
fi

if [[ ! -f "$ENTRYPOINT" ]]; then
    echo "Python entry point not found: $ENTRYPOINT" >&2
    exit 1
fi

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

PACKAGE_ZIP="$TMP_DIR/spark_llm_summarization.zip"

"$PYTHON_BIN" - "$ROOT/src" "$PACKAGE_ZIP" <<'PY'
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile
import sys

src = Path(sys.argv[1])
output = Path(sys.argv[2])
package = src / "spark_llm_summarization"

if not package.is_dir():
    raise SystemExit(f"Project package not found: {package}")

with ZipFile(output, "w", ZIP_DEFLATED) as archive:
    for path in sorted(package.rglob("*")):
        if path.is_file() and "__pycache__" not in path.parts:
            archive.write(path, path.relative_to(src))
PY

SPARK_SUBMIT="$(
    "$PYTHON_BIN" - <<'PY'
from pathlib import Path
import pyspark

print(Path(pyspark.__file__).resolve().parent / "bin" / "spark-submit")
PY
)"

if [[ ! -x "$SPARK_SUBMIT" ]]; then
    echo "spark-submit not found in the active PySpark installation: $SPARK_SUBMIT" >&2
    exit 1
fi

"$SPARK_SUBMIT" \
    --master "$MASTER_URL" \
    --total-executor-cores 3 \
    --conf spark.executor.cores=1 \
    --conf spark.executor.resource.gpu.amount=1 \
    --conf spark.task.resource.gpu.amount=1 \
    --conf spark.pyspark.python="$WORKER_PYTHON" \
    --conf spark.driver.host="$DRIVER_HOST" \
    --conf spark.driver.port="$DRIVER_PORT" \
    --conf spark.ui.port="$APP_UI_PORT" \
    --py-files "$PACKAGE_ZIP" \
    "$ENTRYPOINT" \
    "$@"
