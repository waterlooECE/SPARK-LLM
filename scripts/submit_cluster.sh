#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
PYTHON_BIN="${PYTHON_BIN:-$ROOT/.venv/bin/python}"

if [[ ! -x "$PYTHON_BIN" ]]; then
    echo "Driver Python not found: $PYTHON_BIN. Run uv sync --frozen first." >&2
    exit 1
fi

exec "$PYTHON_BIN" "$ROOT/scripts/submit_cluster.py" "$@"
