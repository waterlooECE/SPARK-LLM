"""Supervise one scheduler allocation, including its private Spark processes.

This module uses only the standard library so an attempt can retain and execute
its exact supervisor without depending on a mutable installation.
"""

import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import time
import uuid
from urllib.request import urlopen


def publish(path: Path, record: dict) -> None:
    """Replace a small durable state record atomically."""
    temporary = path.with_suffix(".tmp")
    with temporary.open("w") as stream:
        json.dump(record, stream, indent=2)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())

    temporary.replace(path)


def owned_processes(token: str) -> list[int]:
    """Find live Linux processes carrying this allocation's exact ownership token."""
    if not token or not Path("/proc/self/environ").exists():
        return []

    marker = f"SPARK_LLM_QUEUE_TOKEN={token}".encode()
    processes = []
    for directory in Path("/proc").iterdir():
        if not directory.name.isdigit():
            continue

        pid = int(directory.name)
        if pid <= 1 or pid == os.getpid():
            continue

        try:
            if directory.stat().st_uid != os.getuid():
                continue

            status = (directory / "stat").read_text().rsplit(")", 1)[1].split()[0]
            if status != "Z" and marker in (directory / "environ").read_bytes().split(
                b"\0"
            ):
                processes.append(pid)
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            continue

    return processes


def cleanup(children: list[subprocess.Popen], token: str) -> bool:
    """Stop only this allocation's process groups and marked descendants."""
    linux = Path("/proc/self/environ").exists()
    for signum, seconds in ((signal.SIGTERM, 5), (signal.SIGKILL, 5)):
        signalled = set()
        if not linux:
            for child in children:
                try:
                    os.killpg(child.pid, signum)
                except ProcessLookupError:
                    pass

        deadline = time.monotonic() + seconds
        while True:
            remaining = owned_processes(token)
            targets = set(remaining)
            if linux:
                targets.update(child.pid for child in children if child.poll() is None)

            for pid in targets - signalled:
                try:
                    os.kill(pid, signum)
                except ProcessLookupError:
                    pass

                signalled.add(pid)

            for child in children:
                child.poll()

            if not remaining and all(child.poll() is not None for child in children):
                return True

            if time.monotonic() >= deadline:
                break

            time.sleep(0.1)

    return False


def _check_stop(directory: Path, interrupted: list[bool]) -> None:
    if interrupted[0] or (directory / "cancel.json").exists():
        raise InterruptedError("Allocation cancelled")


def _wait_ready(service, children, directory, interrupted):
    deadline = time.monotonic() + 60
    while True:
        _check_stop(directory, interrupted)
        if time.monotonic() >= deadline:
            raise TimeoutError("Private Spark service did not become ready")

        if any(child.poll() is not None for child in children):
            raise RuntimeError("A private Spark service stopped during startup")

        try:
            with urlopen(service["ready_url"], timeout=1) as stream:
                state = json.load(stream)

            if not service.get("require_worker") or any(
                worker["state"] == "ALIVE" for worker in state.get("workers", [])
            ):
                return
        except (OSError, ValueError):
            pass

        time.sleep(0.2)


def supervise(request_path: Path) -> int:
    """Run an attempt at most once and retain completion and cleanup evidence."""
    directory = request_path.resolve().parent
    request = json.loads(request_path.read_text())
    token = request["token"]
    if request["format_version"] != 1 or str(uuid.UUID(token)) != token:
        raise ValueError("Invalid allocation request identity")

    interrupted = [False]
    children = []
    streams = []
    previous_handlers = {}

    with (directory / "execution.lock").open("a+") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return 0

        finish = directory / "finish.json"
        if finish.exists():
            return json.loads(finish.read_text())["exit_code"]

        if (directory / "start.json").exists():
            raise RuntimeError("Stale allocation start; review cleanup before retrying")

        started = time.time()
        publish(
            directory / "start.json",
            dict(token=token, pid=os.getpid(), started_unix=started),
        )
        outcome = dict(token=token, exit_code=1, cleanup_complete=False)
        environment = dict(
            os.environ, **request["environment"], SPARK_LLM_QUEUE_TOKEN=token
        )
        try:
            for signum in (signal.SIGINT, signal.SIGTERM):
                previous_handlers[signum] = signal.signal(
                    signum, lambda *_: interrupted.__setitem__(0, True)
                )

            _check_stop(directory, interrupted)
            config = Path(request["config_path"]).read_bytes()
            if hashlib.sha256(config).hexdigest() != request["config_sha256"]:
                raise ValueError("Frozen configuration changed while queued")

            for port in request["ports"]:
                with socket.socket() as connection:
                    connection.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                    connection.bind(("127.0.0.1", port))

            if request["services"]:
                active = subprocess.check_output(
                    ["nvidia-smi", "--query-compute-apps=pid", "--format=csv,noheader"],
                    text=True,
                    timeout=10,
                ).strip()
                if active:
                    raise RuntimeError(
                        "GPU compute processes exist at allocation start"
                    )

            for service in request["services"]:
                log = (directory / service["log"]).open("ab")
                streams.append(log)
                children.append(
                    subprocess.Popen(
                        service["command"],
                        cwd=request["cwd"],
                        env=environment,
                        stdout=log,
                        stderr=subprocess.STDOUT,
                        start_new_session=True,
                    )
                )
                _wait_ready(service, children, directory, interrupted)

            log = (directory / "application.log").open("ab")
            streams.append(log)
            application = subprocess.Popen(
                request["command"],
                cwd=request["cwd"],
                env=environment,
                stdout=log,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
            children.append(application)
            while application.poll() is None:
                _check_stop(directory, interrupted)
                if any(child.poll() is not None for child in children[:-1]):
                    raise RuntimeError(
                        "A private Spark service stopped during execution"
                    )

                time.sleep(0.2)

            outcome["exit_code"] = application.returncode
        except InterruptedError as error:
            outcome.update(exit_code=130, error=str(error))
        except Exception as error:
            outcome["error"] = f"{type(error).__name__}: {error}"
        finally:
            outcome["cleanup_complete"] = cleanup(children, token)
            if not outcome["cleanup_complete"]:
                outcome.update(
                    exit_code=1, error="Allocation process cleanup is incomplete"
                )

            for stream in streams:
                stream.close()

            for signum, handler in previous_handlers.items():
                signal.signal(signum, handler)

            outcome["finished_unix"] = time.time()
            outcome["allocation_elapsed_seconds"] = outcome["finished_unix"] - started
            publish(finish, outcome)

    return outcome["exit_code"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("request", type=Path, nargs="?")
    parser.add_argument("--discover", action="store_true")
    args = parser.parse_args()
    if args.discover:
        devices = subprocess.check_output(
            [
                "nvidia-smi",
                "--query-gpu=uuid",
                "--format=csv,noheader",
            ],
            text=True,
        ).splitlines()
        if len(devices) != 1 or not devices[0].startswith("GPU-"):
            raise ValueError("Queued allocation must expose exactly one GPU UUID")

        print(json.dumps(dict(name="gpu", addresses=devices)))
        return 0

    if args.request is None:
        parser.error("request is required")

    return supervise(args.request)


if __name__ == "__main__":
    raise SystemExit(main())
