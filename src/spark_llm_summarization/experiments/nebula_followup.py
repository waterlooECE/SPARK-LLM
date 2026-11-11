"""Run a separate calibration screen only after verified predecessor cohorts."""

from datetime import datetime, timezone
import fcntl
from fnmatch import fnmatch
import hashlib
from pathlib import Path
import shutil
import subprocess
import time

from ..artifacts import file_sha256, read_json
from ..execution.queued_job import publish
from .output_budget import run_output_budget
from .runner import load_campaign
from .study_session import _verified_checkpoints, session_status
from .workflow_completion import require_completed_workflow


ASSET_PATTERNS = ("*.json", "*.safetensors", "*.txt", "*.model", "*.jinja")


def predecessors_complete(plan: dict) -> bool:
    """Require both completed workflows, saved checkpoints and full audits."""
    operation = Path(plan["predecessor_operation"])
    if file_sha256(operation / "plan.json") != plan["predecessor_plan_sha256"]:
        raise ValueError("Predecessor sequence binding changed")

    definition = read_json(operation / "plan.json")
    status = read_json(operation / "status.json")
    if status["state"] == "failed":
        raise RuntimeError("Predecessor sequence failed; recovery needs review")

    if status["state"] != "complete":
        return False

    expected = [item["id"] for item in definition["studies"]]
    if status["completed"] != expected:
        raise ValueError("Predecessor completion does not include both models")

    for item in definition["studies"]:
        checkpoint = Path(definition["checkpoint_root"]) / item["id"]
        require_completed_workflow(
            checkpoint,
            session_status(checkpoint),
            campaign="input-shape",
            campaign_id=item["campaign_id"],
            requirements_sha256=item["requirements_sha256"],
            required_pairs=item["required_output_pairs"],
        )

        counts = _verified_checkpoints(checkpoint, ("input-shape",), complete=True)[
            "input-shape"
        ]
        if (
            counts["campaign_id"] != item["campaign_id"]
            or counts["successful_runs"] != 33
            or counts["checkpoint_receipts"] != 33
        ):
            raise ValueError("A predecessor lacks 33 verified successful runs")

        receipt = read_json(operation / (item["id"] + "-complete.json"))
        audits = sorted((checkpoint / "control").glob("input-shape-*-audit-*.json"))
        if not audits or file_sha256(audits[-1]) != receipt["audit_sha256"]:
            raise ValueError("Predecessor full-audit receipt changed")

        audit = read_json(audits[-1])
        if (
            audit["campaign_id"] != item["campaign_id"]
            or audit["plan_sha256"] != item["plan_sha256"]
            or audit["full_validation"] is not True
            or audit["local_and_server_reports_identical"] is not True
            or audit["summary_sha256"]
            != file_sha256(checkpoint / "input-shape/reports/summary.json")
        ):
            raise ValueError("Predecessor audit does not bind its current results")

    return True


def quota_available(text: str, filesystem: str) -> int:
    """Read quota's KiB block columns, failing closed for an unknown mount."""
    lines = text.splitlines()
    for index, line in enumerate(lines):
        fields = line.split()
        if not fields or fields[0] != filesystem:
            continue

        values = fields[1:]
        if not values and index + 1 < len(lines):
            values = lines[index + 1].split()
        used, soft, hard = [int(value.rstrip("*")) for value in values[:3]]
        limits = [value for value in (soft, hard) if value > 0]
        if not limits:
            raise ValueError("No explicit account quota was reported")

        return max(0, min(limits) - used) * 1024

    raise ValueError("Cannot bind account quota to the model-cache filesystem")


def resource_snapshot(cache: Path) -> dict:
    """Measure account quota, filesystem space and currently available host RAM."""
    filesystem = (
        subprocess.check_output(
            ["df", "--output=source", str(cache)], text=True, timeout=15
        )
        .splitlines()[-1]
        .strip()
    )
    quota = subprocess.check_output(["quota", "-w"], text=True, timeout=15)
    memory = {}
    for line in Path("/proc/meminfo").read_text().splitlines():
        name, value = line.split(":", 1)
        memory[name] = int(value.split()[0]) * 1024

    return dict(
        quota_available_bytes=quota_available(quota, filesystem),
        filesystem_available_bytes=shutil.disk_usage(cache).free,
        ram_available_bytes=memory["MemAvailable"],
    )


def resource_decision(plan: dict, snapshot: dict, missing_bytes: int) -> dict:
    """Apply recorded engineering reserves; these estimates do not prove capacity."""
    disk_required = missing_bytes + plan["disk_reserve_bytes"]
    disk_available = min(
        snapshot["quota_available_bytes"], snapshot["filesystem_available_bytes"]
    )
    return dict(
        **snapshot,
        disk_required_bytes=disk_required,
        ram_required_bytes=plan["ram_required_bytes"],
        ready=(
            disk_available >= disk_required
            and snapshot["ram_available_bytes"] >= plan["ram_required_bytes"]
        ),
    )


def model_assets(config: dict) -> list[dict]:
    """Fetch pinned file metadata without downloading model weights."""
    from huggingface_hub import HfApi, try_to_load_from_cache

    model = config["model"]
    cache = config["cache"]["model_dir"]
    info = HfApi().model_info(
        model["name"], revision=model["revision"], files_metadata=True
    )
    if info.sha != model["revision"]:
        raise ValueError("Model metadata revision differs from the frozen screen")

    assets = []
    for item in info.siblings:
        if not any(fnmatch(item.rfilename, pattern) for pattern in ASSET_PATTERNS):
            continue
        if type(item.size) is not int or item.size <= 0:
            raise ValueError("Model asset has no valid published size")

        cached = try_to_load_from_cache(
            model["name"], item.rfilename, revision=model["revision"], cache_dir=cache
        )
        present = isinstance(cached, str) and Path(cached).is_file()
        present = present and Path(cached).stat().st_size == item.size
        lfs = item.lfs
        checksum = (
            lfs.get("sha256") if isinstance(lfs, dict) else getattr(lfs, "sha256", None)
        )
        if item.rfilename.endswith(".safetensors") and not checksum:
            raise ValueError("Weight file has no published SHA-256")

        assets.append(
            dict(
                name=item.rfilename,
                size_bytes=item.size,
                sha256=checksum,
                present=present,
                cached_path=cached if present else None,
            )
        )

    if not any(item["name"].endswith(".safetensors") for item in assets):
        raise ValueError("No model weights in the pinned asset inventory")

    return assets


def download_asset(config: dict, asset: dict) -> None:
    """Download one immutable asset, checking published weight bytes afterward."""
    from huggingface_hub import hf_hub_download

    path = asset.get("cached_path")
    if not asset["present"]:
        path = hf_hub_download(
            config["model"]["name"],
            asset["name"],
            revision=config["model"]["revision"],
            cache_dir=config["cache"]["model_dir"],
        )
    if Path(path).stat().st_size != asset["size_bytes"]:
        raise ValueError("Downloaded model asset size differs")

    if asset["sha256"]:
        with Path(path).open("rb") as stream:
            checksum = hashlib.file_digest(stream, "sha256").hexdigest()
        if checksum != asset["sha256"]:
            raise ValueError("Downloaded model weight checksum differs")

    asset.update(present=True, cached_path=str(path))


def run_followup(plan_path: Path) -> dict:
    """Wait without touching predecessors; gate downloads, then reuse the screen runner."""
    plan_path = plan_path.resolve()
    plan = read_json(plan_path)
    operation = plan_path.parent
    screen = Path(plan["screen"])
    if file_sha256(screen / "screen-plan.json") != plan["screen_plan_sha256"]:
        raise ValueError("Frozen follow-up screen changed")

    screen_plan = read_json(screen / "screen-plan.json")
    if screen_plan["expected_pilots"] != 3 or len(screen_plan["groups"]) != 1:
        raise ValueError("Follow-up must contain exactly three calibration pilots")

    campaign = screen / "groups" / screen_plan["groups"][0]["id"]
    frozen = load_campaign(campaign)
    config = read_json(campaign / frozen["conditions"][0]["config"])
    if config["model"] != plan["model"] or frozen["purpose"] != "calibration":
        raise ValueError("Follow-up model or purpose differs")

    status = dict(state="running", cloud_backups=False, benchmark_launch=False)

    def phase(name, **fields):
        status.update(
            phase=name, updated_utc=datetime.now(timezone.utc).isoformat(), **fields
        )
        publish(operation / "status.json", status)

    def wait_for_resources(missing_bytes):
        while True:
            try:
                snapshot = resource_snapshot(Path(config["cache"]["model_dir"]))
            except (OSError, ValueError, subprocess.SubprocessError) as error:
                phase(
                    "waiting_for_resources",
                    resources=dict(ready=False, error=str(error)),
                )
                time.sleep(plan["poll_seconds"])
                continue

            decision = resource_decision(plan, snapshot, missing_bytes)
            phase(
                "resource_check" if decision["ready"] else "waiting_for_resources",
                resources=decision,
            )
            if decision["ready"]:
                return
            time.sleep(plan["poll_seconds"])

    with (operation / "operation.lock").open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            phase("waiting_for_predecessors")
            while not predecessors_complete(plan):
                time.sleep(plan["poll_seconds"])
            publish(operation / "predecessors-verified.json", dict(success=True))

            phase("asset_metadata")
            assets = model_assets(config)
            publish(
                operation / "model-assets.json", dict(model=plan["model"], files=assets)
            )
            for asset in assets:
                missing = sum(
                    item["size_bytes"] for item in assets if not item["present"]
                )
                wait_for_resources(missing)
                phase(
                    "verify_cached_asset" if asset["present"] else "download_asset",
                    asset=asset["name"],
                )
                download_asset(config, asset)
                publish(
                    operation / "model-assets.json",
                    dict(model=plan["model"], files=assets),
                )

            wait_for_resources(0)
            phase("capacity_and_pilots")
            outcome = run_output_budget(screen)
            if outcome["state"] != "complete" or outcome["completed_pilots"] != 3:
                raise ValueError("Calibration screen did not finish all three pilots")

            status["state"] = "complete"
            phase("screen_verified", screen=str(screen))
            return status
        except BaseException as error:
            status.update(state="failed", error=str(error))
            phase("stopped_for_review")
            raise
