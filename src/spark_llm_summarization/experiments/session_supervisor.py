"""Retain workflow logs and terminal outcomes outside the results quota."""

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time


def diagnostic_directory(batch: Path) -> Path:
    """Create an account-private fallback directory on the host's temporary disk."""
    base = Path(tempfile.gettempdir()) / f"spark-llm-diagnostics-{os.getuid()}"
    if base.is_symlink():
        raise ValueError("Diagnostic directory cannot be a symbolic link")

    base.mkdir(mode=0o700, exist_ok=True)
    if base.stat().st_uid != os.getuid():
        raise ValueError("Diagnostic directory belongs to another account")

    base.chmod(0o700)
    directory = base / batch.parent.parent.name / batch.name
    directory.mkdir(parents=True, mode=0o700, exist_ok=True)
    return directory


def publish_failure(batch: Path, outcome: dict) -> None:
    """Expose a failed process through normal progress records when writable."""
    from spark_llm_summarization.artifacts import json_bytes

    request = json.loads((batch / "request.json").read_text())
    if not request.get("local_study"):
        return

    terminal = json.loads((batch / "status.json").read_text())
    if terminal.get("state") == "complete":
        return

    roots = [Path(request["local_study"])]
    if request.get("on_server"):
        roots.append(Path(request["remote_study"]))

    for root in roots:
        path = root / "status.json"
        value = json.loads(path.read_text()) if path.is_file() else {}
        value.update(
            state="failed",
            phase="workflow_exited",
            error=f"Workflow exited with code {outcome['child_returncode']}; see {outcome['log']}",
            updated_utc=outcome["finished_utc"],
        )
        temporary = root / ".workflow-exit.json.tmp"
        temporary.write_bytes(json_bytes(value))
        temporary.replace(path)


def supervise(request_path: Path, lock_fd: int) -> int:
    """Keep the workflow lock and capture exits, including killed child processes."""
    from spark_llm_summarization.artifacts import json_bytes
    from spark_llm_summarization.experiments.storage import copy_file_atomic

    batch = request_path.resolve().parent
    diagnostics = diagnostic_directory(batch)
    requested = []
    process = subprocess.Popen(
        [
            sys.executable,
            str(batch / "source/scripts/run_study_session.py"),
            str(request_path),
            "--lock-fd",
            str(lock_fd),
        ],
        pass_fds=(lock_fd,),
        stdin=subprocess.DEVNULL,
        start_new_session=True,
    )

    def interrupt(signum, frame):
        if not requested:
            requested.append((signum, time.monotonic()))
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGINT)

    previous = {
        number: signal.signal(number, interrupt)
        for number in (signal.SIGINT, signal.SIGTERM)
    }
    try:
        while process.poll() is None:
            if requested:
                elapsed = time.monotonic() - requested[0][1]
                if elapsed > 40:
                    os.killpg(process.pid, signal.SIGKILL)
                elif elapsed > 30:
                    os.killpg(process.pid, signal.SIGTERM)

            time.sleep(0.1)

        code = process.wait()
    finally:
        for number, handler in previous.items():
            signal.signal(number, handler)

    outcome = dict(
        finished_utc=datetime.now(timezone.utc).isoformat(),
        child_pid=process.pid,
        child_returncode=code,
        requested_signal=requested[0][0] if requested else None,
        state="complete" if code == 0 else "failed",
        log=str(diagnostics / "workflow.log"),
    )
    (diagnostics / "supervisor.json").write_bytes(json_bytes(outcome))
    try:
        temporary = batch / ".supervisor.json.tmp"
        temporary.write_bytes(json_bytes(outcome))
        temporary.replace(batch / "supervisor.json")
        copy_file_atomic(diagnostics / "workflow.log", batch / "workflow.log")
        if code != 0:
            publish_failure(batch, outcome)
    except (OSError, ValueError) as error:
        outcome["results_write_error"] = str(error)
        (diagnostics / "supervisor.json").write_bytes(json_bytes(outcome))

    return code if code >= 0 else 128 - code


def main():
    arguments = sys.argv[1:]
    if len(arguments) != 3 or arguments[1] != "--lock-fd":
        raise ValueError("Supervisor requires REQUEST --lock-fd FD")

    return supervise(Path(arguments[0]), int(arguments[2]))


if __name__ == "__main__":
    raise SystemExit(main())
