"""Separate, queued output-budget pilots using the existing calibration runner."""

from copy import deepcopy
from datetime import datetime, timezone
import fcntl
import json
import os
import shlex
from pathlib import Path
import random
import subprocess
import sys
import time

from ..artifacts import file_sha256, read_json, write_new
from ..config import load_config
from ..execution.queued_job import publish
from ..measurement.summary_endings import screen_campaign_endings
from ..measurement.summary_validation import validate_summaries
from .bundles import create_bundle, extract_bundle, verify_bundle
from .calibration import validate_capacity
from .capacity import CAPACITY_WIDTHS
from .catalog import load_catalog
from .gpu_identity import review_gpu_identity
from .gpu_queue import queued_executor, require_clean_attempts
from .nebula_admission import (
    queued_check_command,
    run_queued_check,
    validate_preparation,
)
from .preparation import deployment_config
from .runner import (
    attempt_state,
    attempts_for,
    freeze_campaign,
    load_campaign,
    run_campaign,
    validate_attempt,
)


def prepare_output_budget(recipe: Path, output: Path) -> dict:
    """Freeze the declared budget pilots on the same disjoint source reports."""
    recipe, output = recipe.resolve(), output.resolve()
    definition = read_json(recipe)
    if (
        definition["purpose"] != "calibration"
        or definition["budgets"] not in ([256, 512], [1024])
        or definition["shapes"] != [[2048, 1], [2048, 15], [30720, 1]]
    ):
        raise ValueError("Output-budget screen requires the declared matched matrix")

    merge_source_tokens = definition.get("merge_source_tokens")
    if definition["budgets"] == [1024] and merge_source_tokens is None:
        raise ValueError("The 1024-token screen needs an explicit merge source limit")

    if merge_source_tokens is not None and (
        type(merge_source_tokens) is not int or merge_source_tokens <= 0
    ):
        raise ValueError("Merge source limit must be a positive integer")

    root = Path(__file__).resolve().parents[3]
    profile = load_catalog(root)[definition["deployment_preset"]]
    if profile.execution_backend != "gpu_submit" or not profile.connection:
        raise ValueError("Output-budget screen needs a queued deployment preset")

    deployment = profile.connection
    worker_python = deployment.get("WORKER_PYTHON", "")
    if not worker_python or worker_python.startswith("/absolute/path/"):
        raise ValueError("Set WORKER_PYTHON to the deployed worker interpreter")

    base_configs = {
        model["id"]: deployment_config(
            load_config(recipe.parent / model["config"]), deployment
        )
        for model in definition["models"]
    }

    output.mkdir(parents=True, exist_ok=False)
    groups, source_identity = [], None
    for model in definition["models"]:
        manifest = read_json(recipe.parent / model["manifest"])
        evaluation = read_json(recipe.parent / model["evaluation_manifest"])
        identity = [
            (row["document_id"], row["text_sha256"], row["reference_sha256"])
            for row in manifest["documents"]
        ]
        if len(identity) != 24 or manifest["profile"] != "calibration":
            raise ValueError("Budget pilots require the 24 calibration reports")

        if source_identity is not None and identity != source_identity:
            raise ValueError("Both models must use identical source/reference order")

        source_identity = identity
        if {row[1] for row in identity} & {
            row["text_sha256"] for row in evaluation["documents"]
        }:
            raise ValueError("Budget pilot reports overlap evaluation sources")

        for budget in definition["budgets"]:
            identifier = f"{model['id']}-o{budget}"
            inputs = output / "preparation" / identifier
            inputs.mkdir(parents=True)
            config = deepcopy(base_configs[model["id"]])
            config["generation"]["max_new_tokens"] = budget
            if merge_source_tokens is not None:
                config["merge"]["max_source_tokens"] = merge_source_tokens

            write_new(inputs / "base.json", config)
            write_new(inputs / "manifest.json", manifest)
            lines = [
                "format_version = 1",
                'base_config = "base.json"',
                'purpose = "calibration"',
                "repetitions = 1",
                f"run_order_seed = {definition['seed']}",
            ]
            for size, width in definition["shapes"]:
                lines.extend(
                    [
                        "",
                        "[[conditions]]",
                        f'id = "s{size}-b{width}"',
                        'manifest = "manifest.json"',
                        'partition_policy = "token_balanced"',
                        "gpu_workers = 1",
                        "partitions = 12",
                        f"chunk_source_tokens = {size}",
                        f"chunk_width = {width}",
                        'scheduling_mode = "document_owned"',
                        'weight_format = "fp16"',
                    ]
                )
            (inputs / "campaign.toml").write_text("\n".join(lines) + "\n")
            campaign = output / "groups" / identifier
            plan = freeze_campaign(inputs / "campaign.toml", campaign)
            groups.append(
                dict(
                    id=identifier,
                    model=model["id"],
                    budget=budget,
                    campaign_id=plan["campaign_id"],
                    plan_sha256=file_sha256(campaign / "plan.json"),
                )
            )

    random.Random(definition["seed"]).shuffle(groups)
    plan = dict(
        format_version=1,
        purpose="calibration",
        groups=groups,
        expected_pilots=len(groups) * len(definition["shapes"]),
        reports_per_pilot=24,
        recipe=definition,
        recipe_sha256=file_sha256(recipe),
        deployment=dict(
            preset=profile.id,
            worker_python=deployment["WORKER_PYTHON"],
            model_cache=deployment.get("MODEL_CACHE", ""),
        ),
        interpretation="Single calibration timing per condition. No benchmark launch or automatic budget selection; factual support needs source inspection.",
    )
    write_new(output / "screen-plan.json", plan)
    return plan


def _check_runtime_paths(config: dict) -> None:
    """Reject missing host-local executables and an explicit offline model cache."""
    executables = {
        "worker Python": Path(config["spark"]["worker_python"]),
        "Java": Path(config["spark"]["java_home"]) / "bin/java",
    }
    for label, path in executables.items():
        if not path.is_file() or not os.access(path, os.X_OK):
            raise ValueError(f"Unavailable {label} executable: {path}")

    model_cache = config["cache"]["model_dir"]
    if model_cache and not Path(model_cache).is_dir():
        raise ValueError(f"Unavailable model cache directory: {model_cache}")


def run_output_budget(study: Path) -> dict:
    """Run capacity, preparation and declared pilots; archive accepted results."""
    study = study.resolve()
    plan = read_json(study / "screen-plan.json")
    control = study / "control"
    control.mkdir(exist_ok=True)
    archives = []
    status = dict(
        state="running",
        completed_pilots=0,
        target=plan["expected_pilots"],
        archives=archives,
    )

    def phase(name, **details):
        status.update(
            phase=name, updated_utc=datetime.now(timezone.utc).isoformat(), **details
        )
        publish(study / "status.json", status)

    def archive(source, name):
        target = study / "bundles" / (name + ".tar.gz")
        if target.exists():
            verify_bundle(target, directory=source)
        else:
            create_bundle(source, target)
        archives.append(
            dict(
                name=target.name,
                sha256=file_sha256(target),
                source=source.relative_to(study).as_posix(),
            )
        )
        phase("result_archived")

    with (control / "output-budget.lock").open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            for group in plan["groups"]:
                campaign = study / "groups" / group["id"]
                if file_sha256(campaign / "plan.json") != group["plan_sha256"]:
                    raise ValueError("Frozen output-budget campaign changed")

                frozen = load_campaign(campaign)
                for condition in frozen["conditions"]:
                    _check_runtime_paths(load_config(campaign / condition["config"]))

                source = campaign / "source"
                proofs = []
                short_widths = list(CAPACITY_WIDTHS[: CAPACITY_WIDTHS.index(15) + 1])
                for size, widths in ((2048, short_widths), (30720, [1])):
                    condition = next(
                        row
                        for row in frozen["conditions"]
                        if row["id"] == f"s{size}-b1"
                    )
                    directory = study / "capacity" / group["id"] / f"s{size}"
                    config = campaign / condition["config"]
                    phase("capacity", group=group["id"], source_tokens=size)
                    command = queued_check_command(
                        source,
                        config,
                        "check_batch_capacity.py",
                        [
                            "--widths",
                            *map(str, widths),
                            "--output",
                            str(directory / "result"),
                        ],
                    )
                    run_queued_check(command, source=source, directory=directory)
                    validate_capacity(
                        read_json(directory / "result/capacity.json"),
                        load_config(config),
                    )
                    proofs.append(directory / "result")
                    archive(directory, f"{group['id']}-capacity-s{size}")

                for run in frozen["order"]:
                    condition = next(
                        row
                        for row in frozen["conditions"]
                        if row["id"] == run["condition_id"]
                    )
                    config, manifest = (
                        campaign / condition[key] for key in ("config", "manifest")
                    )
                    preflight = (
                        study
                        / "preparation-checks"
                        / group["id"]
                        / (condition["id"] + ".json")
                    )
                    preflight.parent.mkdir(parents=True, exist_ok=True)
                    phase("preparation", group=group["id"], run=run["run_id"])
                    if not preflight.exists():
                        with preflight.with_suffix(".log").open("x") as stream:
                            subprocess.run(
                                [
                                    sys.executable,
                                    str(source / "scripts/preflight_preparation.py"),
                                    "--config",
                                    str(config),
                                    "--manifest",
                                    str(manifest),
                                    "--partitions",
                                    "12",
                                    "--output",
                                    str(preflight),
                                ],
                                cwd=source,
                                env=dict(
                                    os.environ,
                                    PYTHONPATH=str(source / "src"),
                                    OMP_NUM_THREADS="1",
                                    TOKENIZERS_PARALLELISM="false",
                                ),
                                stdout=stream,
                                stderr=subprocess.STDOUT,
                                check=True,
                            )
                    validate_preparation(read_json(preflight), config, manifest)
                    previous = attempts_for(campaign, run["run_id"])
                    if previous and attempt_state(previous[-1]) != "success":
                        raise ValueError(
                            "A retained pilot needs review; no automatic retry"
                        )

                    phase("pilot", group=group["id"], run=run["run_id"])
                    if not previous:
                        require_clean_attempts(campaign)
                        run_campaign(campaign, executor=queued_executor, max_runs=1)
                        previous = attempts_for(campaign, run["run_id"])
                    if not previous or attempt_state(previous[-1]) != "success":
                        raise RuntimeError(
                            "Output-budget pilot failed; results retained"
                        )

                    validate_attempt(campaign, frozen, condition, previous[-1])
                    identity = review_gpu_identity([previous[-1] / "result"], proofs)
                    if not identity["capacity_compatibility_success"]:
                        raise ValueError(
                            "Pilot GPU identity or capacity does not match"
                        )
                    archive(previous[-1], f"{group['id']}-{run['run_id']}")
                    status["completed_pilots"] += 1
                    phase("pilot_verified")

                phase("quality_analysis", group=group["id"])
                analysis = study / "analysis" / group["id"]
                if not (analysis / "quality/quality-report.json").exists():
                    validate_summaries(campaign, analysis / "quality")
                if not (analysis / "endings/screen.json").exists():
                    screen_campaign_endings(campaign, analysis / "endings")
                archive(analysis, f"{group['id']}-quality")

            status["state"] = "complete"
            phase("finished")
            return status
        except BaseException as error:
            status.update(state="failed", error=str(error))
            phase("stopped_for_review")
            raise


def collect_output_budget(
    server: str, remote: str, output: Path, watch: bool, *, ssh_key: Path | None = None
) -> None:
    """Copy only completed archives; a disconnected collector cannot stop GPU jobs."""
    ssh_options = ["-o", "BatchMode=yes", "-o", "ConnectTimeout=15"]
    if ssh_key is not None:
        ssh_key = ssh_key.expanduser().resolve()
        if not ssh_key.is_file():
            raise ValueError("Collector SSH key file does not exist")
        ssh_options.extend(["-i", str(ssh_key)])

    output.mkdir(parents=True, exist_ok=True)
    while True:
        command = shlex.join(["python3", "-", remote])
        program = (
            "from pathlib import Path\nimport sys\n"
            "path=Path(sys.argv[1])/'status.json'\n"
            'print(path.read_text() if path.exists() else \'{"state":"starting","archives":[]}\')\n'
        )
        result = subprocess.run(
            ["ssh", *ssh_options, server, command],
            input=program,
            text=True,
            capture_output=True,
        )
        if result.returncode:
            if not watch:
                raise RuntimeError(result.stderr)
            print(
                "Collector connection unavailable; server execution continues.",
                flush=True,
            )
            time.sleep(30)
            continue

        status = json.loads(result.stdout)
        transfer_failed = False
        for archive in status.get("archives", []):
            name = archive["name"]
            if Path(name).name != name or not name.endswith(".tar.gz"):
                raise ValueError("Unexpected remote archive name")

            target = output / "bundles" / name
            target.parent.mkdir(exist_ok=True)
            if not target.exists():
                incoming = target.with_name(target.name + ".incoming")
                for suffix, local in (
                    ("", incoming),
                    (".sha256", Path(str(incoming) + ".sha256")),
                ):
                    try:
                        subprocess.run(
                            [
                                "scp",
                                *ssh_options,
                                f"{server}:{remote}/bundles/{name}{suffix}",
                                str(local),
                            ],
                            check=True,
                        )
                    except subprocess.CalledProcessError:
                        if not watch:
                            raise
                        transfer_failed = True
                        break
                if transfer_failed:
                    break
                verify_bundle(incoming)
                Path(str(incoming) + ".sha256").rename(Path(str(target) + ".sha256"))
                incoming.rename(target)

            if file_sha256(target) != archive["sha256"]:
                raise ValueError("Collected archive differs from server status")

            member = Path(archive["source"])
            if member.is_absolute() or ".." in member.parts:
                raise ValueError("Collected result path escapes the local study")
            destination = output / member
            if not destination.exists():
                destination.parent.mkdir(parents=True, exist_ok=True)
                extract_bundle(target, destination)
                print(f"Verified local result: {destination}", flush=True)
            else:
                verify_bundle(target, directory=destination)

        (output / "collected-status.json").write_text(
            json.dumps(status, indent=2) + "\n"
        )
        if not watch or (
            not transfer_failed and status["state"] in {"complete", "failed"}
        ):
            return
        time.sleep(20)
