"""Checkpoint operations executed with a campaign's frozen package on the server."""

import hashlib
import json
import os
import re
import socket
import subprocess
import sys
from pathlib import Path
from urllib.request import urlopen


def read_deferrals(path):
    """Read a campaign-bound review and verify its accompanying evidence bytes."""
    path = Path(path).resolve()
    review = json.loads(path.read_text())
    required = {"format_version", "campaign_id", "conditions", "evidence"}
    if (
        not isinstance(review, dict)
        or set(review) != required
        or review["format_version"] != 1
    ):
        raise ValueError("Unsupported deferral review format")

    conditions = review["conditions"]
    if not isinstance(conditions, list) or not conditions:
        raise ValueError("Deferral review must name conditions and reasons")

    identifiers = []
    for condition in conditions:
        if (
            not isinstance(condition, dict)
            or set(condition) != {"condition_id", "reason"}
            or not isinstance(condition["condition_id"], str)
            or not condition["condition_id"]
            or not isinstance(condition["reason"], str)
            or not condition["reason"].strip()
        ):
            raise ValueError("Deferral requires a condition ID and a concrete reason")

        identifiers.append(condition["condition_id"])

    if len(set(identifiers)) != len(identifiers):
        raise ValueError("Duplicate deferred condition")

    if not isinstance(review["evidence"], list) or not review["evidence"]:
        raise ValueError("Deferral review requires checksum-bound evidence")

    evidence_paths = set()
    for evidence in review["evidence"]:
        if not isinstance(evidence, dict) or set(evidence) != {"path", "sha256"}:
            raise ValueError("Invalid deferral evidence record")

        name, checksum = evidence["path"], evidence["sha256"]
        if (
            not isinstance(name, str)
            or not name
            or Path(name).is_absolute()
            or ".." in Path(name).parts
            or "\\" in name
            or not Path(name).parts
            or Path(name).parts[0] != "evidence"
            or not isinstance(checksum, str)
            or not re.fullmatch(r"[0-9a-f]{64}", checksum)
        ):
            raise ValueError("Deferral evidence needs a relative path and SHA-256")

        source = (path.parent / name).resolve()
        if not source.is_relative_to(path.parent) or source in evidence_paths:
            raise ValueError(
                "Deferral evidence path escapes its review or is duplicated"
            )

        with source.open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != checksum:
                raise ValueError("Deferral evidence checksum differs")

        evidence_paths.add(source)

    return review


def deferred_runs(plan, report, review):
    """Defer only uncompleted repetitions of reviewed, previously failed conditions."""
    if review["campaign_id"] != plan["campaign_id"]:
        raise ValueError("Deferral review belongs to a different frozen campaign")

    known = {condition["id"] for condition in plan["conditions"]}
    states = {run["run_id"]: run["state"] for run in report["runs"]}
    deferred = set()
    for condition in review["conditions"]:
        identifier = condition["condition_id"]
        if identifier not in known:
            raise ValueError("Deferral review names an unknown condition")

        runs = [run for run in plan["order"] if run["condition_id"] == identifier]
        observed = {states[run["run_id"]] for run in runs}
        if "failed" not in observed or observed - {"success", "failed", "pending"}:
            raise ValueError(
                "Deferral requires a retained failure and no unfinished or invalid work"
            )

        deferred.update(
            run["run_id"] for run in runs if states[run["run_id"]] != "success"
        )

    return deferred


def require_prior_runs(plan, report, run, deferred=()):
    """Keep the frozen order except for explicitly reviewed unavailable runs."""
    states = {row["run_id"]: row["state"] for row in report["runs"]}
    if run["run_id"] in deferred:
        raise ValueError("Cannot submit a deferred run")

    if any(
        states[row["run_id"]] != "success" and row["run_id"] not in deferred
        for row in plan["order"][: run["order_index"]]
    ):
        raise ValueError("An earlier frozen condition is incomplete or invalid")


def controller_directory(root, checksum):
    if not isinstance(checksum, str) or not re.fullmatch(r"[0-9a-f]{64}", checksum):
        raise ValueError("Invalid continuation controller checksum")

    return root / "control" / ("continuation-" + checksum)


def verified_controller(root, checksum):
    """Check the separate orchestration snapshot without replacing campaign source."""
    from spark_llm_summarization.artifacts import file_sha256
    from spark_llm_summarization.experiments.bundles import verify_bundle

    directory = controller_directory(root, checksum)
    archive = directory / "controller.tar.gz"
    if file_sha256(archive) != checksum:
        raise ValueError("Continuation controller archive changed")

    payload = directory / "payload"
    verify_bundle(archive, directory=payload)
    return payload


def worker_runtime(expected):
    """Import dependencies in a fresh CPU process without initializing CUDA."""
    program = (
        "import json\n"
        "from importlib import metadata\n"
        "import torch, transformers, pyspark, numpy, tokenizers, safetensors, jinja2\n"
        "from transformers import AutoTokenizer, AutoModelForCausalLM\n"
        "print(json.dumps({name: metadata.version(name) for name in "
        + repr(list(expected))
        + "}))\n"
    )
    try:
        result = subprocess.run(
            [sys.executable, "-c", program],
            capture_output=True,
            text=True,
            timeout=90,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        return dict(ok=False, error=str(error), python=sys.executable)

    if result.returncode:
        return dict(
            ok=False,
            error=result.stderr[-6000:],
            exit_code=result.returncode,
            python=sys.executable,
        )

    try:
        packages = json.loads(result.stdout)
    except ValueError:
        return dict(ok=False, error="Dependency probe returned invalid JSON")

    return dict(
        ok=packages == expected,
        packages=packages,
        expected=expected,
        python=sys.executable,
    )


def worker_jvm_runtime(
    java_home: str, master: str, *, proc_root: Path = Path("/proc")
) -> dict:
    """Reject our pool's workers when a Java update replaced their loaded JVM."""
    expected_library = Path(java_home).resolve() / "lib/server/libjvm.so"
    workers = []
    errors = []

    for process in proc_root.glob("[0-9]*"):
        try:
            arguments = (process / "cmdline").read_bytes().split(b"\0")
        except OSError:
            continue

        if (
            b"org.apache.spark.deploy.worker.Worker" not in arguments
            or master.encode() not in arguments
        ):
            continue

        record = dict(pid=int(process.name), loaded_libraries=[])
        workers.append(record)
        try:
            mappings = (process / "maps").read_text().splitlines()
            for line in mappings:
                fields = line.split(maxsplit=5)
                if len(fields) != 6 or "/lib/server/libjvm.so" not in fields[5]:
                    continue

                name = fields[5]
                record["loaded_libraries"].append(name)
                if name.endswith(" (deleted)"):
                    errors.append(f"Spark worker {process.name} uses replaced Java files")
                    break

                library = Path(name)
                if (
                    library.resolve() != expected_library
                    or library.stat().st_ino != int(fields[4])
                ):
                    errors.append(f"Spark worker {process.name} JVM mapping differs")
                    break

            if not record["loaded_libraries"]:
                errors.append(f"Cannot identify Spark worker {process.name} JVM library")
        except OSError as error:
            errors.append(f"Cannot inspect Spark worker {process.name}: {error}")

    if not workers:
        errors.append("Cannot identify a Spark worker for the configured master")

    return dict(ok=not errors, workers=workers, errors=errors)


def probe(options):
    """Read pool ownership and check imports before admitting another job."""
    host = socket.gethostname().split(".")[0]
    record = dict(
        host=host,
        gpu_applications=subprocess.check_output(
            [
                "nvidia-smi",
                "--query-compute-apps=pid,process_name,used_gpu_memory",
                "--format=csv,noheader",
            ],
            text=True,
        ).strip(),
    )
    if host == options["driver_host"].split(".")[0]:
        with urlopen(options["master_ui"] + "/json/", timeout=5) as stream:
            master = json.load(stream)

        record["active_applications"] = [app["id"] for app in master["activeapps"]]
        record["workers"] = [
            dict(
                host=worker["host"],
                state=worker["state"],
                cores_used=worker["coresused"],
            )
            for worker in master["workers"]
        ]

    occupied = record["gpu_applications"] or record.get("active_applications")
    if options.get("runtime_packages") is not None and not occupied:
        record["runtime"] = worker_runtime(options["runtime_packages"])
        if options.get("java_home") and options.get("master"):
            jvm = worker_jvm_runtime(options["java_home"], options["master"])
            record["runtime"]["jvm"] = jvm
            record["runtime"]["ok"] = record["runtime"]["ok"] and jvm["ok"]

    return record


def _validation_source():
    """Read the separately captured adapter, including for older frozen packages."""
    if "VALIDATION_SOURCE" in globals():
        return globals()["VALIDATION_SOURCE"]

    return Path(__file__).with_name("validation_cache.py").read_text()


def validation_context(root, campaign, *, full_audit=False):
    """Load validation reuse without installing files into the frozen package."""
    source = _validation_source()
    namespace = {"__name__": "study_checkpoint_validation"}
    namespace["RAW_CACHE_SOURCE"] = _raw_cache_source()
    exec(compile(source, "<checkpoint validation>", "exec"), namespace)
    return namespace["cached_validation"](
        campaign,
        root / "control/validation-cache" / campaign.name,
        implementation_sha256=hashlib.sha256((source + _raw_cache_source()).encode()).hexdigest(),
        full_audit=full_audit,
    )


def _raw_cache_source():
    if "RAW_CACHE_SOURCE" in globals():
        return globals()["RAW_CACHE_SOURCE"]

    return Path(__file__).with_name("raw_cache.py").read_text()


def _raw_cache(root, campaign):
    """Load recovery support beside an unchanged frozen campaign package."""
    namespace = {"__name__": "checkpoint_raw_cache"}
    exec(_raw_cache_source(), namespace)
    return namespace["RawResultCache"](root, campaign.name)


def validation_command(arguments, root, campaign):
    """Run the original CLI with checksum-bound reuse in its isolated interpreter."""
    source = _validation_source()
    program = (
        "import runpy, sys\n"
        "namespace = {'__name__': 'study_checkpoint_validation'}\n"
        f"namespace['RAW_CACHE_SOURCE'] = {_raw_cache_source()!r}\n"
        f"exec({source!r}, namespace)\n"
        "sys.argv = sys.argv[1:]\n"
        "with namespace['cached_validation'](\n"
        f"    {str(campaign)!r},\n"
        f"    {str(root / 'control/validation-cache' / campaign.name)!r},\n"
        "    implementation_sha256="
        f"{hashlib.sha256((source + _raw_cache_source()).encode()).hexdigest()!r},\n"
        "):\n"
        "    runpy.run_path(sys.argv[0], run_name='__main__')\n"
    )
    return [arguments[0], "-c", program, *arguments[1:]]


def run_attempt(root, campaign, plan, options):
    """Run at most one frozen condition and bundle its retained outcome."""
    from spark_llm_summarization.artifacts import file_sha256, read_json
    from spark_llm_summarization.experiments.analysis import report_campaign
    from spark_llm_summarization.experiments.bundles import create_bundle, verify_bundle
    from spark_llm_summarization.experiments.runner import (
        attempt_state,
        attempts_for,
        campaign_lock,
    )

    run = next(run for run in plan["order"] if run["run_id"] == options["run_id"])
    index = run["order_index"] + 1
    prefix = f"{options['campaign']}-{index:03d}-{run['run_id']}"
    prior = attempts_for(campaign, run["run_id"])
    retry = bool(options.get("retry_incomplete"))
    state = attempt_state(prior[-1]) if prior else "pending"
    incomplete = bool(prior) and state != "success"

    if state == "unfinished" and not retry:
        raise ValueError(
            "Review existing incomplete attempts before requesting a retry"
        )

    if not prior or (incomplete and retry):
        source = campaign / "source"
        continuation = options.get("controller_sha256")
        if continuation:
            payload = verified_controller(root, continuation)
            source = payload / "source"

        arguments = [
            sys.executable,
            str(source / "scripts/run_experiments.py"),
            "run",
            str(campaign),
            "--max-runs",
            "1",
        ]
        if options.get("execution_backend") == "gpu_submit":
            queue_checksum = options.get("queue_controller_sha256")
            if queue_checksum:
                if continuation:
                    raise ValueError(
                        "Captured queue control and deferred continuation cannot be combined"
                    )

                control = (root / "control").resolve()
                pointer_path = control / "queue-controller.json"
                if file_sha256(pointer_path) != queue_checksum:
                    raise ValueError("Queue-controller selection changed after capture")

                pointer = read_json(pointer_path)
                controller = (control / pointer["directory"]).resolve()
                if controller.parent != control:
                    raise ValueError("Queue controller escapes its control directory")

                manifest = controller / "manifest.json"
                if file_sha256(manifest) != pointer["manifest_sha256"]:
                    raise ValueError("Queue controller manifest changed")

                metadata = read_json(manifest)
                required_files = {
                    "run_queue_campaign.py", "queue_controller.py", "gpu_queue.py",
                    "queued_job.py",
                }
                if (
                    set(metadata["files"]) != required_files
                    or metadata["identity"]["campaign_id"] != plan["campaign_id"]
                ):
                    raise ValueError("Queue controller belongs to different inputs")

                for name, expected in metadata["files"].items():
                    if file_sha256(controller / name) != expected:
                        raise ValueError(f"Queue-controller source changed: {name}")

                arguments[1] = str(controller / "run_queue_campaign.py")

            adapter = source / "src/spark_llm_summarization/experiments/gpu_queue.py"
            if not adapter.is_file():
                raise ValueError(
                    "Frozen source lacks the queue adapter; prepare a new study"
                )

            arguments.extend(["--execution-backend", "gpu_submit"])

        if continuation:
            arguments.extend(
                ["--run-id", run["run_id"], "--deferrals", str(payload / "review.json")]
            )

        if run.get("stage") is not None:
            arguments.extend(["--through-stage", run["stage"]])

        if incomplete:
            arguments.append("--retry-incomplete")

        environment = dict(
            os.environ,
            PYTHONPATH=str(source / "src"),
            PYTHONDONTWRITEBYTECODE="1",
        )
        number = len(prior) + 1
        invocation = prefix if number == 1 else prefix + f"-attempt-{number:04d}"
        log = root / "control" / (invocation + "-invocation.log")
        log.parent.mkdir(exist_ok=True)
        with log.open("x") as stream:
            subprocess.run(
                validation_command(arguments, root, campaign),
                cwd=campaign / "source",
                env=environment,
                stdout=stream,
                stderr=subprocess.STDOUT,
            )

    attempts = attempts_for(campaign, run["run_id"])
    attempt = attempts[-1]
    number = len(attempts)

    if number > 1:
        prefix += f"-attempt-{number:04d}"

    if not (attempt / "status.json").is_file():
        raise ValueError(
            "Attempt has not stopped; inspect its invocation and driver logs"
        )

    with campaign_lock(campaign):
        report = report_campaign(campaign)
        selected = next(row for row in report["runs"] if row["run_id"] == run["run_id"])
        bundles = {}
        raw_cache = _raw_cache(root, campaign)
        retained = ("attempt", attempt) if number == 1 else ("attempts", attempt.parent)
        for kind, source in (retained, ("reports", campaign / "reports")):
            archive = root / "bundles" / (prefix + "-" + kind + ".tar.gz")
            archive.parent.mkdir(exist_ok=True)
            with raw_cache.materialize_run(run["run_id"]):
                if not archive.exists():
                    raw_cache.restore_original_archive(archive)

                if archive.exists():
                    verify_bundle(archive, directory=source)
                else:
                    create_bundle(source, archive)

            bundles[kind] = dict(path=str(archive), sha256=file_sha256(archive))

        receipt = dict(
            campaign_id=plan["campaign_id"],
            run_id=run["run_id"],
            index=index,
            state=selected["state"],
            status=read_json(attempt / "status.json"),
            bundles=bundles,
            summary_sha256=file_sha256(campaign / "reports/summary.json"),
        )
        if number > 1:
            receipt["attempt_number"] = number

        if options.get("controller_sha256"):
            receipt["controller_sha256"] = options["controller_sha256"]

        return receipt


def _checkpoint_operation(root, campaign, plan, options):
    from spark_llm_summarization.artifacts import file_sha256
    from spark_llm_summarization.experiments.analysis import summarize_campaign
    from spark_llm_summarization.experiments.bundles import create_bundle, verify_bundle

    checksum = options.get("controller_sha256")
    report = summarize_campaign(campaign)
    deferred = set()
    if checksum:
        payload = verified_controller(root, checksum)
        deferred = deferred_runs(plan, report, read_deferrals(payload / "review.json"))

    if options["operation"] == "report":
        result = dict(plan=plan, report=report)
    elif options["operation"] == "attempt":
        run = next(run for run in plan["order"] if run["run_id"] == options["run_id"])
        require_prior_runs(plan, report, run, deferred)
        result = run_attempt(root, campaign, plan, options)
    elif options["operation"] in {"bundle", "checkpoint"}:
        selected = [
            row for row in report["runs"] if row.get("stage") == options.get("stage")
        ]
        checkpoint = options["operation"] == "checkpoint"
        if checkpoint and not deferred:
            raise ValueError("An incomplete checkpoint requires reviewed deferrals")

        allowed = deferred if checkpoint else set()
        if not selected or any(
            row["state"] != "success" and row["run_id"] not in allowed
            for row in selected
        ):
            raise ValueError("Cannot bundle an incomplete or invalid stage")

        stage = options.get("stage") or "evaluation"
        label = "checkpoint-" + checksum[:16] if checkpoint else "complete"
        archive = root / "bundles" / f"{options['campaign']}-{stage}-{label}.tar.gz"
        archive.parent.mkdir(exist_ok=True)
        with _raw_cache(root, campaign).materialize_campaign():
            if archive.exists():
                verify_bundle(archive, directory=campaign)
            else:
                create_bundle(campaign, archive)

        result = dict(path=str(archive), sha256=file_sha256(archive))
    else:
        raise ValueError("Unknown study checkpoint operation")

    return result


def main():
    options = json.loads(sys.argv[1])
    if options["operation"] == "probe":
        print(json.dumps(probe(options)))
        return

    root = Path(options["study"])
    campaign = root / options["campaign"]
    sys.path.insert(0, str(campaign / "source/src"))
    from spark_llm_summarization.artifacts import file_sha256
    from spark_llm_summarization.experiments.runner import load_campaign

    plan = load_campaign(campaign)
    if options.get("campaign_id", plan["campaign_id"]) != plan["campaign_id"]:
        raise ValueError("Server campaign differs from the expected frozen identity")

    checksum = options.get("controller_sha256")
    if options["operation"] == "prepare_controller":
        directory = controller_directory(root, checksum)
        directory.mkdir(parents=True, exist_ok=True)
        installed = (directory / "payload").exists()
        if installed:
            verified_controller(root, checksum)

        print(json.dumps(dict(directory=str(directory), installed=installed)))
        return

    if options["operation"] == "install_controller":
        from spark_llm_summarization.experiments.bundles import extract_bundle

        directory = controller_directory(root, checksum)
        archive = directory / "controller.tar.gz"
        if file_sha256(archive) != checksum:
            raise ValueError("Continuation upload checksum differs")

        extract_bundle(archive, directory / "payload")
        verified_controller(root, checksum)
        print(json.dumps(dict(controller_sha256=checksum)))
        return

    with validation_context(root, campaign, full_audit=options.get("full_audit", False)):
        result = _checkpoint_operation(root, campaign, plan, options)

    print(json.dumps(result))


if __name__ == "__main__":
    main()
