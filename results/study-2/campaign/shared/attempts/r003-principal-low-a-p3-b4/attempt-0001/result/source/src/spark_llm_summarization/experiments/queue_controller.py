"""Capture queue execution code separately from validated inference source.

The copied verifier uses only the standard library. The controller imports the
campaign's frozen implementation and loads its queue adapter separately.
"""

import hashlib
import json
from pathlib import Path
import shutil


CONTROLLER_FILES = {
    "run_queue_campaign.py",
    "queue_controller.py",
    "gpu_queue.py",
    "queued_job.py",
}


def checksum(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _read(path: Path) -> dict:
    return json.loads(path.read_text())


def verify_evidence(study: Path) -> dict:
    """Validate the original decision's inputs and every bound evidence file."""
    campaign = study / "input-shape"
    plan_path = campaign / "plan.json"
    if checksum(plan_path) != (campaign / "plan.sha256").read_text().strip():
        raise ValueError("Frozen campaign plan changed")

    plan = _read(plan_path)
    for name, expected in plan["files"].items():
        path = (campaign / name).resolve()
        if not path.is_relative_to(campaign.resolve()) or checksum(path) != expected:
            raise ValueError(f"Frozen campaign source or input changed: {name}")

    admission = study / "admission"
    decision = _read(admission / "decision.json")
    identity = dict(
        campaign_id=plan["campaign_id"],
        plan_sha256=checksum(plan_path),
        requirements_sha256=checksum(study / "checks/input-shape-required-pairs.json"),
    )
    if decision["identity"] != identity or not decision["files"]:
        raise ValueError("Admission does not bind this frozen campaign")

    for name, expected in decision["files"].items():
        path = (admission / name).resolve()
        if not path.is_relative_to(admission.resolve()) or checksum(path) != expected:
            raise ValueError(f"Admission evidence changed: {name}")

    gpu = _read(admission / "gpu-identity.json")
    pilots = _read(admission / "pilot-review.json")
    if (
        not gpu["capacity_compatibility_success"]
        or not gpu["physical_identity_success"]
    ):
        raise ValueError("GPU identity or exact-shape capacity is unproven")

    if pilots["rejected_runs"] or len(pilots["runs"]) != len(plan["conditions"]):
        raise ValueError("Admission pilot coverage is incomplete or invalid")

    return decision


def require_queue_controller(study: Path) -> dict:
    """Verify a captured executor and its binding to the original admission evidence."""
    control = (study / "control").resolve()
    pointer = _read(control / "queue-controller.json")
    directory = (control / pointer["directory"]).resolve()
    if not directory.is_relative_to(control) or directory.parent != control:
        raise ValueError("Queue controller path escapes the control directory")

    if checksum(directory / "manifest.json") != pointer["manifest_sha256"]:
        raise ValueError("Queue controller manifest changed")

    manifest = _read(directory / "manifest.json")
    decision = verify_evidence(study)
    if (
        manifest.get("format_version") != 1
        or manifest["identity"] != decision["identity"]
        or manifest["admission_sha256"] != checksum(study / "admission/decision.json")
    ):
        raise ValueError(
            "Queue controller does not bind the original admission decision"
        )

    if set(manifest["files"]) != CONTROLLER_FILES:
        raise ValueError("Queue controller source inventory differs")

    for name, expected in manifest["files"].items():
        if checksum(directory / name) != expected:
            raise ValueError(f"Captured queue controller changed: {name}")

    return manifest


def prepare_queue_controller(study: Path, source: Path) -> dict:
    """Capture an execution-only controller after all admission diagnostics have ended."""
    from spark_llm_summarization.artifacts import write_new
    from spark_llm_summarization.execution.queued_job import publish

    decision = verify_evidence(study)
    package = source / "src/spark_llm_summarization"
    files = {
        "run_queue_campaign.py": source / "scripts/run_queue_campaign.py",
        "queue_controller.py": package / "experiments/queue_controller.py",
        "gpu_queue.py": package / "experiments/gpu_queue.py",
        "queued_job.py": package / "execution/queued_job.py",
    }
    hashes = {name: checksum(path) for name, path in files.items()}
    identifier = hashlib.sha256(
        json.dumps(hashes, sort_keys=True).encode()
    ).hexdigest()[:16]
    control = study / "control"
    directory = control / ("queue-controller-" + identifier)
    manifest = dict(
        format_version=1,
        identity=decision["identity"],
        admission_sha256=checksum(study / "admission/decision.json"),
        files=hashes,
    )
    if not directory.exists():
        directory.mkdir(parents=True)
        for name, path in files.items():
            shutil.copyfile(path, directory / name)

        write_new(directory / "manifest.json", manifest)

    publish(
        control / "queue-controller.json",
        dict(
            directory=directory.name,
            manifest_sha256=checksum(directory / "manifest.json"),
        ),
    )
    require_queue_controller(study)
    publish(
        control / "execution-status.json",
        dict(state="complete", phase="admission_verified", ready=True),
    )
    return manifest
