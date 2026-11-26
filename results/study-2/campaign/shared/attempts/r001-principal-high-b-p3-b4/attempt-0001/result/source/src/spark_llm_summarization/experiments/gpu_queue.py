"""Execute frozen single-host Spark attempts through Nebula's GPU queue."""

import fcntl
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import signal
import subprocess
import sys
import time
import uuid

from spark_llm_summarization.execution.queued_job import cleanup, publish


QUEUE_PYTHON = "/opt/gpu-queue/venv/bin/python3"


def build_request(
    command,
    cwd: Path,
    environment: dict,
    directory: Path,
    *,
    supervisor_source: Path | None = None,
) -> dict:
    """Bind the wrapper to the original command and one private Spark allocation."""
    config_path = Path(command[command.index("--config") + 1])
    config_bytes = config_path.read_bytes()
    config = json.loads(config_bytes)
    spark = config["spark"]
    if config["execution"]["gpu_workers"] != 1:
        raise ValueError("gpu-submit supports one GPU on one host")

    if spark["master"] != "spark://127.0.0.1:17677":
        raise ValueError("Queued Spark requires the reserved loopback master")

    if spark["master_ui"] != "http://127.0.0.1:17680":
        raise ValueError("Queued Spark requires the reserved loopback master UI")

    module = importlib.util.find_spec("pyspark")
    if module is None:
        raise ValueError("The queue driver environment needs pinned PySpark")

    spark_class = str(Path(module.origin).parent / "bin/spark-class")
    wrapper = directory / "supervisor.py"
    supervisor_source = (
        supervisor_source or Path(__file__).parents[1] / "execution/queued_job.py"
    )
    shutil.copyfile(supervisor_source, wrapper)
    adapter = directory / "adapter.py"
    shutil.copyfile(__file__, adapter)
    discover = directory / "discover-gpu"
    discover.write_text(
        "#!/bin/sh\nexec "
        + shlex.join(
            [
                sys.executable,
                str(wrapper),
                "--discover",
            ]
        )
        + "\n"
    )
    discover.chmod(0o700)

    selected_environment = {
        name: value
        for name, value in environment.items()
        if name
        in {
            "PYTHONPATH",
            "PYTHONDONTWRITEBYTECODE",
            "OMP_NUM_THREADS",
            "MKL_NUM_THREADS",
            "OPENBLAS_NUM_THREADS",
            "TOKENIZERS_PARALLELISM",
        }
    }
    selected_environment.update(
        JAVA_HOME=spark["java_home"],
        SPARK_LOCAL_IP="127.0.0.1",
        SPARK_WORKER_DIR=str(directory / "worker"),
        SPARK_WORKER_OPTS=(
            "-Dspark.worker.resource.gpu.amount=1 "
            f"-Dspark.worker.resource.gpu.discoveryScript={discover}"
        ),
    )
    services = [
        dict(
            command=[
                spark_class,
                "org.apache.spark.deploy.master.Master",
                "--host",
                "127.0.0.1",
                "--port",
                "17677",
                "--webui-port",
                "17680",
            ],
            log="master.log",
            ready_url=spark["master_ui"] + "/json/",
        ),
        dict(
            command=[
                spark_class,
                "org.apache.spark.deploy.worker.Worker",
                "--host",
                spark["driver_host"],
                "--port",
                "17678",
                "--webui-port",
                "17681",
                "--cores",
                "1",
                "--memory",
                "8G",
                "--work-dir",
                str(directory / "worker"),
                spark["master"],
            ],
            log="worker.log",
            ready_url=spark["master_ui"] + "/json/",
            require_worker=True,
        ),
    ]
    return dict(
        format_version=1,
        token=str(uuid.uuid4()),
        command=command,
        cwd=str(cwd),
        config_sha256=hashlib.sha256(config_bytes).hexdigest(),
        supervisor_sha256=hashlib.sha256(wrapper.read_bytes()).hexdigest(),
        adapter_sha256=hashlib.sha256(adapter.read_bytes()).hexdigest(),
        config_path=str(config_path),
        ports=[
            17677,
            17678,
            17680,
            17681,
            spark["driver_port"],
            spark["application_ui_port"],
        ],
        environment=selected_environment,
        services=services,
    )


def task_state(task_id: str) -> dict:
    """Read our task with the scheduler's environment, without adding dependencies."""
    identifier = str(uuid.UUID(task_id))
    program = (
        "import json,sys; sys.path.insert(0,'/opt/gpu-queue'); "
        "from tasks import app; "
        f"result=app.AsyncResult({identifier!r}); "
        "print(json.dumps({'state':result.state,'detail':str(result.result)}))"
    )
    result = subprocess.run(
        [QUEUE_PYTHON, "-B", "-c", program],
        capture_output=True,
        text=True,
        check=True,
        timeout=20,
    )
    return json.loads(result.stdout)


def wait_for_finish(directory: Path, task_id: str, *, poll_seconds: float = 2) -> int:
    """Require a durable wrapper outcome; Celery SUCCESS alone is insufficient."""
    last_state = None
    while True:
        finish = directory / "finish.json"
        if finish.exists():
            outcome = json.loads(finish.read_text())
            request = json.loads((directory / "request.json").read_text())
            if outcome["token"] != request["token"] or not outcome["cleanup_complete"]:
                raise RuntimeError(
                    "Queue outcome has no matching complete cleanup proof"
                )

            return outcome["exit_code"]

        state = task_state(task_id)
        if state != last_state:
            publish(directory / "scheduler.json", dict(task_id=task_id, **state))
            last_state = state

        if state["state"] in {"FAILURE", "REVOKED", "SUCCESS"}:
            if finish.exists():
                continue

            raise RuntimeError(
                f"Queue task {state['state']} without a wrapper finish; "
                f"review {directory} before retrying"
            )

        time.sleep(poll_seconds)


def queued_executor(
    command, *, cwd, env, log, supervisor_source: Path | None = None
) -> int:
    """Submit exactly once; ambiguous submissions and incomplete cleanup stop the study."""
    output = Path(command[command.index("--output") + 1])
    directory = output.parent / "queue"
    directory.mkdir(exist_ok=False)
    request = build_request(
        command, Path(cwd), env, directory, supervisor_source=supervisor_source
    )
    publish(directory / "request.json", request)
    publish(
        directory / "submission.json",
        dict(state="submitting", submitted_unix=time.time()),
    )
    queue_command = [
        "gpu-submit",
        sys.executable,
        str(directory / "supervisor.py"),
        str(directory / "request.json"),
    ]
    with (directory / "submission.log").open("xb") as stream:
        submitted = subprocess.run(
            queue_command,
            cwd=directory,
            stdout=stream,
            stderr=subprocess.STDOUT,
            timeout=60,
        )

    submission = (directory / "submission.log").read_text()
    match = re.search(r"Task ID\s*:\s*([0-9a-f-]{36})", submission)
    if submitted.returncode or match is None:
        raise RuntimeError(
            f"Queue acceptance is uncertain; inspect {directory / 'submission.log'}. "
            "Do not resubmit automatically."
        )

    task_id = str(uuid.UUID(match[1]))
    publish(
        directory / "submission.json",
        dict(
            state="accepted",
            task_id=task_id,
            submitted_unix=time.time(),
            scheduler_log=submission.strip(),
        ),
    )
    try:
        return wait_for_finish(directory, task_id)
    except KeyboardInterrupt:
        publish(directory / "cancel.json", dict(reason="Controller interrupted"))
        subprocess.run(["gpu-cancel", task_id], capture_output=True, timeout=30)
        raise
    finally:
        log.write(f"Queue task: {task_id}\nAllocation logs: {directory}\n")
        log.flush()


def require_clean_attempts(campaign: Path) -> None:
    """Prevent retries from overlapping an allocation whose cleanup is unknown."""
    for request in campaign.glob("attempts/*/attempt-*/queue/request.json"):
        directory = request.parent
        finish = directory / "finish.json"
        outcome = json.loads(finish.read_text()) if finish.exists() else {}
        expected_token = json.loads(request.read_text())["token"]
        if (
            not outcome.get("cleanup_complete")
            or outcome.get("token") != expected_token
        ):
            raise ValueError(f"Prior queue allocation needs recovery: {directory}")


def cancel_allocation(directory: Path) -> dict:
    """Cancel or recover this attempt only; retain failed measurements unchanged."""
    directory = directory.resolve()
    request = json.loads((directory / "request.json").read_text())
    token = str(uuid.UUID(request["token"]))
    finish = directory / "finish.json"
    if finish.exists():
        outcome = json.loads(finish.read_text())
        if outcome["token"] != token:
            raise ValueError("Finish record belongs to another allocation")

        if outcome.get("cleanup_complete"):
            return outcome

    publish(directory / "cancel.json", dict(reason="Explicit allocation recovery"))
    submitted = directory / "submission.json"
    submission = json.loads(submitted.read_text()) if submitted.exists() else {}
    if submission.get("task_id"):
        task_id = str(uuid.UUID(submission["task_id"]))
        subprocess.run(["gpu-cancel", task_id], check=True, timeout=30)

    deadline = time.monotonic() + 30
    with (directory / "execution.lock").open("a+") as lock:
        while True:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                start = directory / "start.json"
                if start.exists():
                    pid = json.loads(start.read_text())["pid"]
                    process = Path("/proc") / str(pid)
                    try:
                        arguments = (process / "cmdline").read_bytes().split(b"\0")
                        if (
                            process.stat().st_uid == os.getuid()
                            and str(directory / "supervisor.py").encode() in arguments
                            and str(directory / "request.json").encode() in arguments
                        ):
                            os.kill(pid, signal.SIGTERM)
                    except (ProcessLookupError, FileNotFoundError):
                        pass

                if time.monotonic() >= deadline:
                    raise RuntimeError(
                        "Supervisor did not release its lock; allocation remains blocked"
                    )

                time.sleep(0.2)

        if finish.exists() and json.loads(finish.read_text()).get("cleanup_complete"):
            return json.loads(finish.read_text())

        if not cleanup([], token):
            raise RuntimeError(
                "Owned allocation processes remain; do not submit another job"
            )

        outcome = dict(
            token=token,
            exit_code=130,
            cleanup_complete=True,
            recovered_unix=time.time(),
            error="Explicit allocation recovery",
        )
        publish(finish, outcome)
        return outcome
