"""Collect and validate pre-measurement evidence for the one-GPU Nebula study."""

from datetime import datetime, timezone
import fcntl
import os
from pathlib import Path
import subprocess
import sys

from spark_llm_summarization.artifacts import file_sha256, read_json, write_new
from spark_llm_summarization.data.govreport import resolve_raw_files
from spark_llm_summarization.execution.queued_job import publish
from spark_llm_summarization.experiments.admission_window import (
    KINDS as DOCUMENT_SCHEDULE_KINDS,
    historical_streaming_reference,
)
from spark_llm_summarization.experiments.calibration import calibration_report
from spark_llm_summarization.experiments.capacity import CAPACITY_WIDTHS
from spark_llm_summarization.experiments.chunk_sizes import INPUT_VOLUME_KIND
from spark_llm_summarization.experiments.gpu_identity import (
    review_gpu_identity,
    saved_pool_identity,
)
from spark_llm_summarization.experiments.gpu_queue import (
    queued_executor,
    wait_for_finish,
)
from spark_llm_summarization.experiments.nebula_admission_reuse import (
    reuse_admission_result,
)
from spark_llm_summarization.experiments.required_comparisons import required_comparisons
from spark_llm_summarization.experiments.runner import load_campaign
from spark_llm_summarization.measurement.summary_validation import read_requirements


def admission_inputs(study: Path) -> tuple[dict, dict]:
    """Bind admission to the frozen campaign and its declared comparison partners."""
    campaign = study / "input-shape"
    plan = load_campaign(campaign)
    requirements = study / "checks/input-shape-required-pairs.json"
    declared, _ = read_requirements(requirements, plan)

    comparisons = plan["comparisons"]
    matched_followup = False
    if len(comparisons) == 1:
        (comparison,) = comparisons
        matched_followup = comparison["kind"] in DOCUMENT_SCHEDULE_KINDS or (
            comparison["kind"] == INPUT_VOLUME_KIND
            and len(comparison["conditions"]) == 2
            and comparison.get("unmatched_batch_widths") == [2]
        )

    if matched_followup:
        expected = required_comparisons(plan, lambda path: read_json(campaign / path))

        if (
            plan["purpose"] != "benchmark"
            or not plan["calibration"]
            or any(
                row["gpu_workers"] != 1 or row["partitions"] != 12
                for row in plan["conditions"]
            )
            or declared["comparisons"] != expected["comparisons"]
        ):
            raise ValueError(
                "Nebula matched follow-ups require one GPU, twelve partitions "
                "and all declared same-repetition comparisons"
            )
    elif len(plan["order"]) != 33 or len(declared["comparisons"]) != 45:
        raise ValueError("Nebula admission requires the declared 33 runs and 45 pairs")

    return plan, dict(
        campaign_id=plan["campaign_id"],
        plan_sha256=file_sha256(campaign / "plan.json"),
        requirements_sha256=file_sha256(requirements),
    )


def require_admission(study: Path) -> dict:
    """Require an unchanged successful admission decision, preserving CPU preparation."""
    path = study / "admission/decision.json"
    if not path.is_file():
        raise ValueError(
            "Nebula capacity and actual-manifest admission checks are required"
        )

    _, identity = admission_inputs(study)
    decision = read_json(path)
    if decision.get("identity") != identity:
        raise ValueError(
            "Nebula admission is incomplete or belongs to different inputs"
        )

    if not decision.get("files"):
        raise ValueError("Nebula admission has no checksum-bound evidence")

    for name, checksum in decision["files"].items():
        target = (study / "admission" / name).resolve()
        if not target.is_relative_to((study / "admission").resolve()):
            raise ValueError("Admission evidence path escapes its directory")

        if file_sha256(target) != checksum:
            raise ValueError(f"Admission evidence changed: {name}")

    if decision.get("ready") is not True:
        from spark_llm_summarization.experiments.queue_controller import verify_evidence

        verify_evidence(study)

    return dict(decision, ready=True)


def _cpu(command, *, source: Path, log: Path):
    environment = dict(
        os.environ,
        PYTHONPATH=str(source / "src"),
        OMP_NUM_THREADS="1",
        TOKENIZERS_PARALLELISM="false",
    )
    with log.open("xb") as stream:
        subprocess.run(
            command,
            cwd=source,
            env=environment,
            stdout=stream,
            stderr=subprocess.STDOUT,
            check=True,
        )


def run_queued_check(command, *, source: Path, directory: Path):
    """Submit or resume a queued diagnostic without retrying a failed allocation."""
    directory.mkdir(parents=True, exist_ok=True)
    queue = directory / "queue"
    if queue.exists():
        request = read_json(queue / "request.json")
        if request["command"] != command:
            raise ValueError(
                "Existing admission request differs; preserve and review it"
            )

        receipt = read_json(queue / "submission.json")
        if not receipt.get("task_id"):
            raise ValueError(
                "Queue acceptance is uncertain; review the retained submission"
            )

        code = wait_for_finish(queue, receipt["task_id"])
    else:
        with (directory / "driver.log").open("x") as log:
            code = queued_executor(
                command,
                cwd=source,
                env=dict(os.environ, PYTHONPATH=str(source / "src")),
                log=log,
            )

    if code:
        raise RuntimeError(f"Admission job failed with code {code}: {directory}")


def queued_check_command(
    source: Path, config: Path, script: str, arguments: list[str]
) -> list[str]:
    """Use the frozen Spark launcher and its script-specific argument contract."""
    forwarded = []
    if script not in {"cluster_smoke.py", "run_pipeline.py"}:
        forwarded = ["--config", str(config)]

    return [
        sys.executable,
        str(source / "scripts/submit_cluster.py"),
        "--config",
        str(config),
        "scripts/" + script,
        *forwarded,
        *arguments,
    ]


def validate_preparation(receipt: dict, config: Path, manifest: Path) -> None:
    """Require successful preparation of these exact frozen inputs."""
    workload = read_json(manifest)
    if receipt["input_file_sha256"] != dict(
        config=file_sha256(config), manifest=file_sha256(manifest)
    ):
        raise ValueError("CPU preparation belongs to different frozen inputs")

    if (
        receipt["source_content_and_reference_hashes_verified"] is not True
        or receipt["document_count"] != workload["statistics"]["document_count"]
        or receipt["total_source_tokens"]
        != workload["statistics"]["total_source_tokens"]
    ):
        raise ValueError("CPU preparation source coverage differs from the manifest")


def run_admission(study: Path, *, reuse: dict[str, Path] | None = None) -> dict:
    """Run CPU preparation and queued diagnostics; never submit benchmark runs."""
    study = study.resolve()
    reuse = reuse or {}
    plan, identity = admission_inputs(study)
    campaign = study / "input-shape"
    source = campaign / "source"
    output = study / "admission"
    output.mkdir(exist_ok=True)
    control = study / "control"
    control.mkdir(exist_ok=True)

    def phase(name, **fields):
        publish(
            output / "status.json",
            dict(
                state="running",
                phase=name,
                updated_utc=datetime.now(timezone.utc).isoformat(),
                **fields,
            ),
        )

    with (control / "admission.lock").open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if (output / "decision.json").exists():
            return require_admission(study)

        try:
            first = plan["conditions"][0]
            config_path = campaign / first["config"]
            config = read_json(config_path)
            phase("download_assets")
            if not (output / "model-download.json").exists():
                attempt = len(list(output.glob("model-download-*.log"))) + 1
                _cpu(
                    [
                        sys.executable,
                        str(source / "scripts/prepare_model.py"),
                        "--config",
                        str(config_path),
                    ],
                    source=source,
                    log=output / f"model-download-{attempt}.log",
                )
                write_new(output / "model-download.json", dict(model=config["model"]))

            dataset = config["dataset"]
            resolve_raw_files(
                dataset_name=dataset["name"],
                split=dataset["split"],
                revision=dataset["revision"],
                cache_dir=dataset.get("cache_dir"),
                local_files_only=False,
            )
            phase("model_smoke")
            smoke = output / "smoke"
            command = queued_check_command(
                source,
                config_path,
                "cluster_smoke.py",
                ["--model-smoke", "--output", str(smoke / "smoke.json")],
            )
            run_queued_check(command, source=source, directory=smoke)
            report = read_json(smoke / "smoke.json")
            if len(report["workers"]) != 1 or not report["workers"][0]["success"]:
                raise ValueError(
                    "Queued model smoke did not verify one successful worker"
                )

            capacity_conditions, required_widths = {}, {}
            for condition in plan["conditions"]:
                saved_config = read_json(campaign / condition["config"])
                limit = saved_config["chunking"]["max_source_tokens"]
                batching = saved_config["batching"]
                merge_width = batching["merge_width"]
                previous_width, _ = capacity_conditions.get(limit, (0, None))
                if merge_width > previous_width:
                    capacity_conditions[limit] = (merge_width, condition["config"])

                required_widths[limit] = max(
                    required_widths.get(limit, 15 if limit == 2048 else 1),
                    merge_width,
                    batching["chunk_width"],
                )

            proof_dirs = []
            for limit, (merge_width, capacity_config) in capacity_conditions.items():
                directory = output / f"capacity-s{limit}"
                required_width = required_widths[limit]
                if required_width not in CAPACITY_WIDTHS:
                    raise ValueError(
                        f"No exact Nebula capacity check for width {required_width}"
                    )

                widths = [width for width in CAPACITY_WIDTHS if width <= required_width]
                phase("capacity", source_tokens=limit, merge_width=merge_width)
                command = queued_check_command(
                    source,
                    campaign / capacity_config,
                    "check_batch_capacity.py",
                    [
                        "--widths",
                        *map(str, widths),
                        "--output",
                        str(directory / "result"),
                    ],
                )
                reused = reuse.get(f"capacity-s{limit}")
                if reused is None:
                    run_queued_check(command, source=source, directory=directory)
                else:
                    reuse_admission_result(
                        reused,
                        directory,
                        campaign=campaign,
                        config=campaign / capacity_config,
                        capacity=True,
                    )
                proof_dirs.append(directory / "result")

            calibration = campaign / plan["calibration"]["path"]
            calibration_manifest = read_json(calibration)
            pilot_dirs, preparations = [], {}
            for condition in plan["conditions"]:
                identifier = condition["id"]
                config_path = campaign / condition["config"]
                manifest = campaign / condition["manifest"]
                evaluation_ids = {
                    row["document_id"] for row in read_json(manifest)["documents"]
                }
                if evaluation_ids & {
                    row["document_id"] for row in calibration_manifest["documents"]
                }:
                    raise ValueError("Admission pilot and evaluation reports overlap")

                phase("actual_manifest_preparation", condition=identifier)
                receipt = output / f"preparation-{identifier}.json"
                if not receipt.exists():
                    _cpu(
                        [
                            sys.executable,
                            str(source / "scripts/preflight_preparation.py"),
                            "--config",
                            str(config_path),
                            "--manifest",
                            str(manifest),
                            "--partitions",
                            "12",
                            "--output",
                            str(receipt),
                        ],
                        source=source,
                        log=output / f"preparation-{identifier}.log",
                    )

                preparations[identifier] = read_json(receipt)
                validate_preparation(preparations[identifier], config_path, manifest)
                phase("validation_pilot", condition=identifier)
                directory = output / ("pilot-" + identifier)
                command = queued_check_command(
                    source,
                    config_path,
                    "run_pipeline.py",
                    [
                        "--manifest",
                        str(calibration),
                        "--run-purpose",
                        "calibration",
                        "--output",
                        str(directory / "result"),
                    ],
                )
                reused = reuse.get("pilot-" + identifier)
                if reused is None:
                    run_queued_check(command, source=source, directory=directory)
                else:
                    reuse_admission_result(
                        reused,
                        directory,
                        campaign=campaign,
                        config=config_path,
                        capacity=False,
                    )
                pilot_dirs.append(directory / "result")

            phase("verify_evidence")
            identity_review = review_gpu_identity(pilot_dirs, proof_dirs)
            write_new(output / "gpu-identity.json", identity_review)
            if not identity_review["capacity_compatibility_success"]:
                raise ValueError(
                    "Saved capacity proof does not cover every pilot's exact controls"
                )

            if "historical_baseline" in plan:
                baseline = historical_streaming_reference(
                    plan, lambda path: read_json(campaign / path)
                )
                (pilot,) = pilot_dirs
                observed = saved_pool_identity(
                    read_json(pilot / "worker-pool.json"), read_json(config_path)
                )
                if set(observed.values()) != {baseline["gpu_uuid"]}:
                    raise ValueError("Pilot GPU differs from the saved historical baseline")

            cost_review = calibration_report(pilot_dirs, capacity_proofs=proof_dirs)
            write_new(output / "pilot-review.json", cost_review)
            if cost_review["rejected_runs"]:
                raise ValueError(
                    "A disjoint pilot did not pass complete-result validation"
                )

            publish(output / "status.json", dict(state="complete", ready=True))
            files = {
                path.relative_to(output).as_posix(): file_sha256(path)
                for path in sorted(output.rglob("*"))
                if path.is_file() and path != output / "status.json"
            }
            decision = dict(
                format_version=1,
                ready=True,
                identity=identity,
                files=files,
            )
            write_new(output / "decision.json", decision)
            return decision
        except BaseException as error:
            publish(output / "status.json", dict(state="failed", error=str(error)))
            raise
