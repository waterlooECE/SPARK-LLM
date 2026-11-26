"""Choose and execute study workflows using the existing experiment tools."""

import argparse
import fcntl
import importlib.util
import json
import math
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from types import SimpleNamespace

from spark_llm_summarization.artifacts import file_sha256
from spark_llm_summarization.experiments.bundles import result_file_signatures
from spark_llm_summarization.experiments.catalog import (
    load_catalog,
    load_personal_settings,
    resolve_study,
    study_settings,
)
from spark_llm_summarization.experiments import workflows
from spark_llm_summarization.experiments.preparation import (
    load_instances,
    preparation_inputs,
    prepare_study,
    register_instance,
)
from spark_llm_summarization.experiments.study import seed_local_campaigns
from spark_llm_summarization.experiments.study_session import (
    launch_session,
    session_active,
    session_status,
)


ROOT = Path(__file__).resolve().parents[3]


def positive_number(value: str) -> float:
    number = float(value)
    if not math.isfinite(number) or number <= 0:
        raise argparse.ArgumentTypeError("must be a positive finite number")

    return number


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(prog="./scripts/study", description=__doc__)
    result.add_argument("--root", type=Path, default=ROOT)
    result.add_argument("--env-file", type=Path, default=Path(".env"))
    commands = result.add_subparsers(dest="command")
    commands.add_parser("studies", help="List shared studies and saved recipes")

    doctor = commands.add_parser("doctor", help="Check local prerequisites")
    doctor.add_argument("study", nargs="?")
    doctor.add_argument(
        "--workflow",
        choices=("analysis", "reproduce", "publication", "prepare", "run"),
        default="analysis",
    )

    plan = commands.add_parser("plan", help="Preview frozen work without SSH")
    plan.add_argument("study")

    resume = commands.add_parser("resume", help="Continue existing frozen work")
    resume.add_argument("study")
    resume.add_argument("--max-hours", type=positive_number)
    resume.add_argument("--retry-run", action="append", default=[])
    resume.add_argument("--analyze", action="store_true")
    resume.add_argument(
        "--on-server",
        action="store_true",
        help="Launch on the Spark driver host so this computer need not stay connected",
    )
    mode = resume.add_mutually_exclusive_group()
    mode.add_argument(
        "--foreground", action="store_true", help="Follow execution in this terminal"
    )
    mode.add_argument("--background", action="store_true", help=argparse.SUPPRESS)

    prepare = commands.add_parser(
        "prepare", help="Freeze fresh measurements from the selected preset"
    )
    prepare.add_argument("study")
    prepare.add_argument(
        "--local-only", action="store_true", help="Freeze and register locally without SSH"
    )

    for action in ("connect", "deploy", "remote-setup", "smoke", "admit"):
        operation = commands.add_parser(
            action, help=f"Use the configured server: {action}"
        )
        operation.add_argument("study")

    status = commands.add_parser("status", help="Show saved progress locally")
    status.add_argument("study")
    status.add_argument("--watch", action="store_true")
    status.add_argument("--remote", action="store_true")
    status.add_argument("--interval", type=positive_number, default=5)

    collect = commands.add_parser("collect", help="Collect and verify a stopped study")
    collect.add_argument("study")

    analyze = commands.add_parser("analyze", help="Export and score collected runs")
    analyze.add_argument("study")
    analyze.add_argument("--output", type=Path)
    analyze.add_argument(
        "--source",
        choices=("auto", "snapshot", "working"),
        default="auto",
        help="Choose collected evidence or controller checkpoints (default: auto)",
    )
    analyze.add_argument(
        "--requirements",
        action="append",
        default=[],
        metavar="CAMPAIGN=PATH",
    )

    reproduce = commands.add_parser("reproduce", help="Reanalyze saved archives")
    reproduce.add_argument("study")
    reproduce.add_argument("--output", type=Path)

    publication = commands.add_parser(
        "publication",
        help="Build the maintained publication independently of a study",
    )
    publication.add_argument("action", choices=("build", "assets", "check"))
    publication.add_argument("--output", type=Path)

    freeze = commands.add_parser(
        "freeze", help="Freeze a prepared server specification"
    )
    freeze.add_argument("study")
    freeze.add_argument("--campaign", required=True)
    freeze.add_argument("--spec", required=True)

    return result


def run_local(root: Path, arguments: list[str], *, capture=False):
    environment = dict(
        os.environ,
        PYTHONPATH=str(root / "src"),
        PYTHONDONTWRITEBYTECODE="1",
    )
    return subprocess.run(
        arguments,
        cwd=root,
        env=environment,
        check=True,
        text=True,
        capture_output=capture,
    )


def project_command(root, action, profile, env_file, *, campaign=None, spec=""):
    """Use the existing guarded server operations with explicit shared settings."""
    if profile.execution_backend == "gpu_submit":
        from spark_llm_summarization.experiments import nebula

        settings = study_settings(profile, load_personal_settings(root, env_file))
        return nebula.project_command(root, action, profile, settings, spec=spec)

    return run_local(
        root,
        [
            "bash",
            str(root / "scripts/project.sh"),
            action,
            str(env_file),
            campaign or profile.campaigns[0],
            "length-scaling",
            spec,
            profile.id,
            profile.directory,
            profile.local_directory,
            " ".join(profile.campaigns),
            profile.deferrals or "",
            "",
        ],
    )


def controller_arguments(root, resolved, settings):
    arguments = [
        sys.executable,
        str(root / "scripts/run_study.py"),
        "--local-study",
        str(resolved.local_study),
        "--remote-study",
        resolved.remote_study,
        "--server",
        settings.get("SERVER") or "not-configured",
        "--remote-python",
        settings.get("STUDY_PYTHON")
        or settings.get("REMOTE_PYTHON")
        or "not-configured",
        "--campaigns",
        *resolved.profile.campaigns,
    ]
    if settings.get("SSH_KEY"):
        arguments.extend(["--ssh-key", settings["SSH_KEY"]])

    if resolved.profile.execution_backend != "spark_standalone":
        arguments.extend(["--execution-backend", resolved.profile.execution_backend])

    if resolved.deferrals:
        arguments.extend(["--deferrals", str(resolved.deferrals)])

    return arguments


def show_plan(root, resolved, settings):
    """Validate and show frozen pending work without changing it or using SSH."""
    result = run_local(
        root,
        [*controller_arguments(root, resolved, settings), "--preview"],
        capture=True,
    )
    stages = json.loads(result.stdout)
    print(f"Study: {resolved.profile.id}: {resolved.profile.description}", flush=True)
    print(f"Local: {resolved.local_study}", flush=True)
    print(f"Server study: {resolved.remote_study}", flush=True)
    print(json.dumps(stages, indent=2), flush=True)
    return stages


def saved_status(resolved):
    path = resolved.local_study / "status.json"
    if path.is_file():
        status = json.loads(path.read_text())
        queue = resolved.local_study / "control/upload-queue/status.json"
        if queue.is_file():
            status["upload_queue"] = json.loads(queue.read_text())

        lock = resolved.local_study / "control/controller.lock"
        if status.get("state") == "running" and lock.is_file():
            with lock.open("r") as stream:
                try:
                    fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    status["local_controller"] = "active"
                else:
                    status["local_controller"] = "inactive"
                    fcntl.flock(stream, fcntl.LOCK_UN)

        return status

    return {"state": "not_started", "local_study": str(resolved.local_study)}


def show_status(root, resolved, env_file, args):
    previous = None
    while True:
        if args.remote:
            project_command(root, "status", resolved.profile, env_file)
        else:
            status = saved_status(resolved)
            workflow = session_status(resolved.local_study)
            if workflow is not None:
                status["workflow"] = workflow
            rendered = json.dumps(status, indent=2, sort_keys=True)
            if rendered != previous:
                print(rendered, flush=True)
                previous = rendered

            if not (workflow and workflow.get("active")) and (
                status["state"] != "running"
                or status.get("local_controller") == "inactive"
            ):
                return 0

        if not args.watch:
            return 0

        time.sleep(args.interval)


def new_output(root: Path, category: str, study: str = "") -> Path:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    return root / "results" / category / study / f"{stamp}-{os.getpid()}"


def quality_requirements(root, resolved, overrides, *, source=None):
    requirements = {}
    if resolved.profile.reproduction:
        for campaign, recipe in resolved.profile.reproduction["campaigns"].items():
            if recipe.get("requirements"):
                requirements[campaign] = root / recipe["requirements"]

    for campaign, relative in resolved.profile.requirements.items():
        if source is not None:
            requirements[campaign] = source / relative
        else:
            snapshot = resolved.local_study / "evidence" / relative
            local = resolved.local_study / relative
            requirements[campaign] = snapshot if snapshot.is_file() else local

    for override in overrides:
        campaign, separator, value = override.partition("=")
        if not separator or campaign not in resolved.profile.campaigns or not value:
            raise ValueError("Requirements must be a selected CAMPAIGN=PATH")

        path = Path(value).expanduser()
        requirements[campaign] = path if path.is_absolute() else root / path

    for path in requirements.values():
        if not path.is_file():
            raise ValueError(f"Required quality comparison file is missing: {path}")

    return requirements


def _newer_analysis_source(resolved, evidence: Path) -> Path:
    """Choose the copy containing the other's unchanged retained attempt history.

    Collection preserves existing working campaigns, while the controller adds
    checkpoints there. File timestamps cannot establish which copy has more work.
    Conflicting histories need an explicit source rather than an inferred merge.
    """
    working_attempts, snapshot_attempts = {}, {}
    for campaign in resolved.profile.campaigns:
        working = resolved.local_study / campaign
        snapshot = evidence / campaign
        if file_sha256(working / "plan.json") != file_sha256(snapshot / "plan.json"):
            raise ValueError(
                "Working and snapshot plans differ; inspect them and choose "
                "--source snapshot or --source working"
            )

        for directory, hashes in (
            (working / "attempts", working_attempts),
            (snapshot / "attempts", snapshot_attempts),
        ):
            if directory.is_symlink():
                raise ValueError(f"Attempt history cannot be a symbolic link: {directory}")

            for relative in result_file_signatures(directory):
                hashes[f"{campaign}/{relative}"] = file_sha256(directory / relative)

            for attempt in directory.glob("*/attempt-*"):
                if not attempt.is_dir() or attempt.is_symlink():
                    raise ValueError(f"Invalid attempt directory: {attempt}")

                relative = attempt.relative_to(directory).as_posix()
                hashes[f"{campaign}/{relative}/"] = ""

    common = working_attempts.keys() & snapshot_attempts.keys()
    conflicting = any(working_attempts[name] != snapshot_attempts[name] for name in common)
    if not conflicting:
        if working_attempts.keys() <= snapshot_attempts.keys():
            return evidence

        if snapshot_attempts.keys() <= working_attempts.keys():
            return resolved.local_study

    raise ValueError(
        "Working and snapshot attempt histories differ; inspect them and choose "
        "--source snapshot or --source working"
    )


def analyze_study(root, resolved, output, overrides, *, source_choice="auto"):
    evidence = resolved.local_study / "evidence"
    running = saved_status(resolved)["state"] == "running"
    if session_active(resolved.local_study) and not running:
        raise ValueError("Final processing is already active; inspect the workflow status")

    if source_choice == "working" and running:
        raise ValueError(
            "Analyze a collected snapshot while a controller is running; "
            "the working campaigns are still changing"
        )

    if source_choice == "snapshot" and not evidence.is_dir():
        raise ValueError("No collected snapshot is available; collect the stopped study")

    source = resolved.local_study
    if source_choice != "working" and evidence.is_dir():
        archive = resolved.local_study / "bundles/study.tar.gz"
        run_local(
            root,
            [
                sys.executable,
                str(root / "scripts/bundle_results.py"),
                "verify",
                str(archive),
                "--directory",
                str(evidence),
            ],
        )
        source = evidence
        working_ready = all(
            (resolved.local_study / name / "plan.json").is_file()
            for name in resolved.profile.campaigns
        )
        if source_choice == "auto" and not running and working_ready:
            source = _newer_analysis_source(resolved, evidence)

    if running and source == resolved.local_study:
        raise ValueError(
            "Analyze a collected snapshot while a controller is running; "
            "the working campaigns are still changing"
        )

    requirements = quality_requirements(root, resolved, overrides, source=source)
    campaigns = {name: source / name for name in resolved.profile.campaigns}
    print(f"Analysis source: {source}", flush=True)
    return workflows.analyze(root, campaigns, output, requirements)


def require_remote_settings(settings):
    for name in ("SERVER", "REMOTE_PYTHON", "REMOTE_CODE"):
        value = settings.get(name, "")
        if not value or "your-wat-id" in value:
            raise ValueError(f"Set {name} in your personal settings first")


def resume_study(root, resolved, settings, env_file, args):
    require_remote_settings(settings)
    if resolved.profile.execution_backend == "gpu_submit":
        if not getattr(args, "on_server", False):
            from spark_llm_summarization.experiments.nebula import launch

            return launch(resolved, settings, args)

        from spark_llm_summarization.experiments.nebula_admission import require_admission

        require_admission(Path(resolved.remote_study))

        from spark_llm_summarization.experiments.queue_controller import (
            prepare_queue_controller,
        )

        if session_active(resolved.local_study):
            raise ValueError("Leave the active study workflow in control")

        prepare_queue_controller(Path(resolved.remote_study), Path(root))

    if session_active(resolved.local_study):
        raise ValueError(
            "This study already has an active execution or analysis workflow"
        )

    on_server = getattr(args, "on_server", False)
    if on_server:
        driver_results = Path(resolved.remote_study).resolve()
        checkpoints = resolved.local_study.resolve()
        if checkpoints.is_relative_to(driver_results) or driver_results.is_relative_to(
            checkpoints
        ):
            raise ValueError(
                "Controller checkpoints and driver results need separate directories"
            )

        if not driver_results.is_dir():
            raise ValueError(
                "--on-server must run on the driver holding this frozen study"
            )

        checkpoints.mkdir(parents=True, exist_ok=True)
        seed_local_campaigns(
            checkpoints,
            driver_results,
            inputs=resolved.profile.requirements.values(),
        )
        if resolved.profile.execution_backend == "gpu_submit":
            if not (checkpoints / "admission").exists():
                shutil.copytree(driver_results / "admission", checkpoints / "admission")

            pointer = driver_results / "control/queue-controller.json"
            if pointer.is_file():
                selection = json.loads(pointer.read_text())
                directory = selection["directory"]
                copied = checkpoints / "control" / directory
                copied.parent.mkdir(exist_ok=True)
                if not copied.exists():
                    shutil.copytree(driver_results / "control" / directory, copied)

                shutil.copyfile(pointer, checkpoints / "control/queue-controller.json")

            require_admission(checkpoints)

    status = saved_status(resolved)
    if status["state"] == "running":
        if status.get("local_controller") == "inactive":
            raise ValueError(
                "Saved progress says running, but the local controller lock is free. "
                "Inspect remote status and unfinished attempts before recovery."
            )

        raise ValueError("A controller is already marked running; inspect status first")

    missing = [
        name
        for name in resolved.profile.campaigns
        if not (resolved.local_study / name / "plan.json").is_file()
    ]
    if missing:
        print("Restoring missing local plans through verified collection.", flush=True)
        project_command(root, "collect", resolved.profile, env_file)

    show_plan(root, resolved, settings)
    window = f"{args.max_hours:g} hours" if args.max_hours is not None else "no limit"
    print(f"New-block admission window: {window}", flush=True)
    requirements = quality_requirements(root, resolved, []) if args.analyze else {}

    message = (
        "The controller runs on this server; the client computer may disconnect."
        if on_server
        else "The local computer must stay awake and connected during execution."
    )
    print(message, flush=True)
    result = launch_session(
        root,
        resolved,
        settings,
        requirements=requirements,
        max_hours=args.max_hours,
        retry_runs=args.retry_run,
        analyze=args.analyze,
        on_server=on_server,
    )
    if result or not args.foreground:
        return result

    show_status(
        root,
        resolved,
        env_file,
        SimpleNamespace(watch=True, remote=False, interval=5),
    )
    outcome = session_status(resolved.local_study)
    if outcome is None or type(outcome.get("exit_code")) is not int:
        raise RuntimeError("The workflow stopped without a final outcome; inspect its log")

    return outcome["exit_code"]


def check_setup(root, profile, env_file, workflow):
    checks = [("Python 3.12", sys.version_info[:2] == (3, 12))]
    modules = ["matplotlib"] if workflow in {"analysis", "reproduce"} else []
    if workflow in {"analysis", "reproduce"}:
        modules.append("rouge_score")

    for module in modules:
        checks.append(
            (f"Python package {module}", importlib.util.find_spec(module) is not None)
        )

    if workflow == "publication":
        for command in ("latexmk", "pdflatex", "bibtex"):
            checks.append((command, shutil.which(command) is not None))

    if workflow == "reproduce":
        if profile is None or profile.reproduction is None:
            raise ValueError("Choose a study with a saved reproduction recipe")

        for recipe in profile.reproduction["campaigns"].values():
            archive = root / recipe["archive"]
            checks.append((str(archive), archive.is_file()))
            checks.append(
                (str(archive) + ".sha256", Path(str(archive) + ".sha256").is_file())
            )

        for key in ("analysis_archive", "control_archive"):
            if key in profile.reproduction:
                archive = root / profile.reproduction[key]
                checks.append((str(archive), archive.is_file()))
                checks.append(
                    (str(archive) + ".sha256", Path(str(archive) + ".sha256").is_file())
                )

        if profile.reproduction.get("deferrals"):
            review = root / profile.reproduction["deferrals"]
            checks.append((str(review), review.is_file()))

    if workflow == "prepare":
        if profile is None or not profile.prepare_enabled:
            raise ValueError("Choose a study with a fresh-measurement preset")

        settings = study_settings(profile, load_personal_settings(root, env_file))
        worker = settings.get("WORKER_PYTHON", "")
        checks.append(
            (
                "WORKER_PYTHON is an absolute path",
                bool(worker) and Path(worker).is_absolute(),
            )
        )

        if profile.preparation_specs:
            for path in preparation_inputs(root, profile):
                checks.append((str(path), path.is_file()))

            print(
                "Shared specification inputs only. GPU capacity and actual-manifest "
                "preparation still require validation before execution."
            )
        else:
            resolved = resolve_study(root, profile, settings)
            for campaign in profile.campaigns:
                plan = resolved.local_study / campaign / "plan.json"
                if plan.is_file():
                    checks.append((str(plan), True))
                elif profile.reproduction:
                    recipe = profile.reproduction["campaigns"][campaign]
                    archive = root / recipe["archive"]
                    checks.append((str(archive), archive.is_file()))
                    checksum = Path(str(archive) + ".sha256")
                    checks.append((str(checksum), checksum.is_file()))
                else:
                    checks.append((str(plan), False))

            quality_requirements(root, resolved, [])

    if workflow == "analysis" and profile is not None:
        settings = study_settings(profile, load_personal_settings(root, env_file))
        resolved = resolve_study(root, profile, settings)
        evidence = resolved.local_study / "evidence"
        source = evidence if evidence.is_dir() else resolved.local_study
        for name in profile.campaigns:
            path = source / name / "plan.json"
            checks.append((str(path), path.is_file()))

        quality_requirements(root, resolved, [])

    if workflow == "run":
        settings = study_settings(profile, load_personal_settings(root, env_file))
        require_remote_settings(settings)
        checks.append(
            (str(root / ".venv/bin/python"), (root / ".venv/bin/python").is_file())
        )
        for command in ("ssh", "scp", "bash"):
            checks.append((command, shutil.which(command) is not None))

        if profile is not None:
            resolved = resolve_study(root, profile, settings)
            for name in profile.campaigns:
                path = resolved.local_study / name / "plan.json"
                checks.append((str(path), path.is_file()))

            if resolved.deferrals:
                checks.append((str(resolved.deferrals), resolved.deferrals.is_file()))

    for label, ready in checks:
        print(f"{'OK' if ready else 'MISSING'}  {label}")

    print(
        "Local checks only. GPU, booking, caches and server readiness are separate checks."
    )
    return 0 if all(ready for _, ready in checks) else 1


def choose(title, options):
    print(f"\n{title}")
    for index, (label, _) in enumerate(options, 1):
        print(f"  {index}. {label}")

    print("  0. Exit")
    while True:
        answer = input("Choose: ").strip()
        if answer == "0":
            return None

        if answer.isdigit() and 1 <= int(answer) <= len(options):
            return options[int(answer) - 1][1]

        print("Enter one of the listed numbers.")


def interactive_arguments(catalog):
    action = choose(
        "What would you like to do?",
        [
            ("Build or check the maintained publication", "publication"),
            ("Reproduce saved experiment results", "reproduce"),
            ("Analyze a collected study", "analyze"),
            ("Start or resume an existing frozen study", "resume"),
            ("Prepare fresh measurements from a shared preset", "prepare"),
            ("View saved progress", "status"),
            ("Check local setup", "doctor"),
            ("Freeze a new campaign from a prepared server specification", "freeze"),
        ],
    )
    if action is None:
        return None

    if action == "publication":
        selected = choose(
            "Publication action",
            [
                ("Build paper PDF", "build"),
                ("Regenerate figures and tables", "assets"),
                ("Check the saved publication", "check"),
            ],
        )
        return [action, selected] if selected else None

    workflow = None
    if action == "doctor":
        workflow = choose(
            "Check prerequisites for",
            [
                ("Local analysis", "analysis"),
                ("Saved reproduction", "reproduce"),
                ("Paper PDF", "publication"),
                ("Fresh measurement preparation", "prepare"),
                ("Experiment execution", "run"),
            ],
        )
        if workflow is None:
            return None

        if workflow == "publication":
            return ["doctor", "--workflow", "publication"]

    profiles = list(catalog.values())
    if action == "reproduce" or workflow == "reproduce":
        profiles = [profile for profile in profiles if profile.reproduction]
    elif action == "prepare" or workflow == "prepare":
        profiles = [profile for profile in profiles if profile.prepare_enabled]

    study = choose(
        "Choose a study",
        [(f"{profile.id}: {profile.description}", profile.id) for profile in profiles],
    )
    if study is None:
        return None

    arguments = [action, study]
    if action == "resume":
        hours = input(
            "Hours for starting new matched blocks (empty: no limit): "
        ).strip()
        if hours:
            arguments.extend(["--max-hours", hours])

        analysis = choose(
            "After the controller stops",
            [
                ("Collect, verify and analyze results", True),
                ("Collect and verify results", False),
            ],
        )
        if analysis is None:
            return None

        if analysis:
            arguments.append("--analyze")

    if action == "doctor":
        arguments.extend(["--workflow", workflow])

    if action == "freeze":
        campaign = choose(
            "Prepared campaign", [(name, name) for name in catalog[study].campaigns]
        )
        if campaign is None:
            return None

        spec = input("Absolute path to the calibrated server specification: ").strip()
        arguments.extend(["--campaign", campaign, "--spec", spec])

    return arguments


def execute(args, catalog):
    root = args.root.resolve()
    env_file = args.env_file.expanduser()
    if not env_file.is_absolute():
        env_file = root / env_file

    if args.command == "studies":
        for profile in catalog.values():
            recipe = "saved recipe" if profile.reproduction else "no saved recipe"
            fresh = "; fresh preset" if profile.prepare_enabled else ""
            print(f"{profile.id}: {profile.description}")
            print(f"  Campaigns: {', '.join(profile.campaigns)}; {recipe}{fresh}")

        return 0

    if args.command == "publication":
        output = args.output
        if output is None and args.action != "check":
            output = new_output(root, "publication-cli")

        return workflows.publication(root, args.action, output)

    name = getattr(args, "study", None)
    if name is not None and name not in catalog:
        raise ValueError(
            f"Unknown study: {name}. Use studies to list registered studies."
        )

    profile = catalog.get(name)
    if args.command == "doctor":
        return check_setup(root, profile, env_file, args.workflow)

    if args.command == "reproduce":
        output = args.output or new_output(root, "reproductions", name)
        return workflows.reproduce(root, profile, output)

    settings = study_settings(profile, load_personal_settings(root, env_file))
    resolved = resolve_study(root, profile, settings)
    if args.command == "prepare":
        if not args.local_only:
            require_remote_settings(settings)

        declarations = (
            {} if profile.preparation_specs else quality_requirements(root, resolved, [])
        )
        instance, archive = prepare_study(root, resolved, settings, declarations)
        if not args.local_only:
            project_command(root, "install", instance, env_file, spec=str(archive))

        register_instance(root, profile.id, instance.id, instance.requirements)
        print(f"Prepared fresh study: {instance.id}")

        if profile.preparation_specs:
            print(
                "CPU-frozen inputs only. Before GPU execution, validate exact-shape "
                "capacity and actual-manifest preparation on the required workers."
            )

        print(f"./scripts/study plan {instance.id}")
        if profile.execution_backend == "spark_standalone":
            print(f"./scripts/study resume {instance.id} --analyze")
        else:
            print("Before resume, pass queued capacity and actual-manifest admission checks.")
        return 0

    if args.command in {"connect", "deploy", "remote-setup", "smoke", "admit"}:
        require_remote_settings(settings)
        if args.command == "admit" and profile.execution_backend != "gpu_submit":
            raise ValueError("Admission commands apply to the queued Nebula study")
        if args.command != "connect" and session_active(resolved.local_study):
            raise ValueError("Leave the active study workflow in control")

        project_command(root, args.command, profile, env_file)
        return 0

    if args.command == "plan":
        show_plan(root, resolved, settings)
        return 0

    if args.command == "status":
        return show_status(root, resolved, env_file, args)

    if args.command == "collect":
        require_remote_settings(settings)
        if session_active(resolved.local_study):
            raise ValueError("Leave the active study workflow in control")

        project_command(root, "collect", profile, env_file)
        return 0

    if args.command == "analyze":
        output = args.output or new_output(root, "study-analysis", name)
        return analyze_study(
            root, resolved, output, args.requirements, source_choice=args.source
        )

    if args.command == "freeze":
        require_remote_settings(settings)
        if session_active(resolved.local_study):
            raise ValueError("Leave the active study workflow in control")

        if not Path(args.spec).is_absolute():
            raise ValueError("--spec must be an absolute path on the server")

        if args.campaign not in profile.campaigns:
            raise ValueError(
                "Register the campaign in configs/studies.toml before freezing"
            )

        project_command(
            root, "freeze", profile, env_file, campaign=args.campaign, spec=args.spec
        )
        return 0

    return resume_study(root, resolved, settings, env_file, args)


def main(argv=None) -> int:
    command_parser = parser()
    args = command_parser.parse_args(argv)
    try:
        catalog = load_instances(args.root.resolve(), load_catalog(args.root.resolve()))
        if args.command is None:
            if not sys.stdin.isatty():
                command_parser.print_help()
                return 0

            selected = interactive_arguments(catalog)
            if selected is None:
                return 0

            invocation = ["./scripts/study"]
            if args.root.resolve() != ROOT:
                invocation.extend(["--root", str(args.root)])

            if args.env_file != Path(".env"):
                invocation.extend(["--env-file", str(args.env_file)])

            print("Command: " + shlex.join([*invocation, *selected]), flush=True)
            args = command_parser.parse_args(
                [
                    "--root",
                    str(args.root),
                    "--env-file",
                    str(args.env_file),
                    *selected,
                ]
            )

        return execute(args, catalog)
    except KeyboardInterrupt:
        print("\nWorkflow interrupted.", file=sys.stderr)
        return 130
    except EOFError:
        return 0
    except subprocess.CalledProcessError as error:
        if error.stderr:
            print(error.stderr.strip(), file=sys.stderr)

        print(f"Workflow step failed (exit {error.returncode}).", file=sys.stderr)
        return error.returncode or 1
    except (OSError, ValueError, RuntimeError, KeyError) as error:
        print(f"Study error: {error}", file=sys.stderr)
        return 1
