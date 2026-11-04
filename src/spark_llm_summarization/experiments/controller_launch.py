"""Launch a captured study controller with retained logs and source hashes."""

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys

from spark_llm_summarization.artifacts import (
    file_sha256,
    json_bytes,
    read_json,
    save_source_snapshot,
)


CAFFEINATE = Path("/usr/bin/caffeinate")
LAUNCHER_FLAGS = {"--background", "--foreground"}


def _capture_controller(study: Path, source_script: Path) -> Path:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    batch = study / "control" / f"batch-{stamp}-{os.getpid()}"
    batch.mkdir(parents=True)
    save_source_snapshot(batch)
    hashes = read_json(batch / "source-hashes.json")
    root = source_script.resolve().parents[1]

    for name in (
        "scripts/run_study.py",
        "scripts/run_experiments.py",
        "pyproject.toml",
        "uv.lock",
        ".python-version",
    ):
        source = root / name
        destination = batch / "source" / name
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, destination)
        hashes[name] = file_sha256(destination)

    (batch / "source-hashes.json").write_bytes(json_bytes(hashes))
    return batch


def _echo(data: bytes, stream) -> None:
    stream.write(data)
    stream.flush()
    sys.stdout.write(data.decode("utf-8", errors="replace"))
    sys.stdout.flush()


def _interrupt(process: subprocess.Popen) -> bytes:
    if process.poll() is None:
        process.send_signal(signal.SIGINT)

    try:
        remaining, _ = process.communicate(timeout=10)
    except subprocess.TimeoutExpired:
        process.terminate()
        try:
            remaining, _ = process.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            remaining, _ = process.communicate()

    return remaining or b""


def launch_controller(
    study: str | Path,
    source_script: str | Path,
    arguments: list[str],
    *,
    background: bool,
    python: str = sys.executable,
) -> int:
    """Run the saved controller, detached or followed in the caller's terminal.

    Both modes retain the same source snapshot, dependency pins, log and launcher
    PID. Foreground execution inherits the terminal's process group so Ctrl-C
    reaches the controller and its local subprocesses. The launcher waits for its
    child and preserves its output before returning the child's exit status.
    """
    study = Path(study).resolve()
    batch = _capture_controller(study, Path(source_script))
    command = [
        python,
        str(batch / "source/scripts/run_study.py"),
        *[argument for argument in arguments if argument not in LAUNCHER_FLAGS],
    ]
    if CAFFEINATE.is_file():
        command = [str(CAFFEINATE), "-i", *command]

    environment = dict(
        os.environ,
        PYTHONPATH=str(batch / "source/src"),
        PYTHONDONTWRITEBYTECODE="1",
        PYTHONUNBUFFERED="1",
    )
    log = batch / "batch.log"
    with log.open("xb") as stream:
        process = subprocess.Popen(
            command,
            cwd=Path.cwd(),
            env=environment,
            stdin=subprocess.DEVNULL,
            stdout=stream if background else subprocess.PIPE,
            stderr=subprocess.STDOUT,
            start_new_session=background,
        )
        (study / "control/launcher.pid").write_text(str(process.pid) + "\n")
        print(json.dumps(dict(launcher_pid=process.pid, log=str(log)), indent=2), flush=True)
        if background:
            return 0

        try:
            for line in process.stdout:
                _echo(line, stream)

            return_code = process.wait()
        except KeyboardInterrupt:
            _echo(_interrupt(process), stream)
            return 130
        except BaseException:
            _interrupt(process)
            raise
        finally:
            process.stdout.close()

    if return_code < 0:
        return 128 - return_code

    return return_code
