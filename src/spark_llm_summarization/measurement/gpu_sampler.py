"""Device sampling independent of Spark's idle Python worker lifetime."""

import json
from pathlib import Path
import subprocess
import sys
import time

from spark_llm_summarization.measurement.traces import EventTrace


def sample_gpu(session, owner_pid, *, lease_seconds=120):
    """Stop on the driver marker, or expire without acknowledgement if it disappears."""
    trace = EventTrace(session, scope="gpu_sampler")
    control = Path(session["directory"]) / "sampling-control"
    previous = None
    refreshed = time.monotonic()
    next_sample = 0
    trace.emit("sampler_started", owner_pid=owner_pid)
    while True:
        try:
            state = control.read_text().strip()
        except OSError:
            state = ""

        if state == "stop":
            trace.emit("sampler_stopped", owner_pid=owner_pid)

            return

        if state.startswith("running") and state != previous:
            previous, refreshed = state, time.monotonic()

        if time.monotonic() - refreshed >= lease_seconds:
            trace.emit("sampler_expired", owner_pid=owner_pid)

            return

        if time.monotonic() >= next_sample:
            try:
                result = subprocess.run(
                    [
                        "nvidia-smi",
                        "--query-gpu=uuid,utilization.gpu,memory.used,memory.total",
                        "--format=csv,noheader,nounits",
                    ],
                    text=True,
                    capture_output=True,
                    check=True,
                    timeout=5,
                )
                lines = result.stdout.strip().splitlines()

                if len(lines) != 1:
                    raise ValueError("Expected one GPU in sampler")

                gpu, utilization, used, total = (
                    item.strip() for item in lines[0].split(",")
                )
                trace.emit(
                    "gpu_sample",
                    owner_pid=owner_pid,
                    gpu_uuid=gpu,
                    utilization_percent=float(utilization),
                    memory_used_bytes=int(float(used) * 2**20),
                    memory_total_bytes=int(float(total) * 2**20),
                )
            except Exception as exc:
                trace.emit("gpu_sample_error", owner_pid=owner_pid, error=str(exc))

            next_sample = time.monotonic() + session["sample_interval_seconds"]

        time.sleep(min(0.25, max(0, next_sample - time.monotonic())))


if __name__ == "__main__":
    sample_gpu(json.loads(sys.argv[1]), int(sys.argv[2]))
