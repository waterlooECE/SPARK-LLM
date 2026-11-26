"""Host operations for the isolated group6 queue workspace."""

from datetime import datetime, timezone
import json
from pathlib import Path
import shlex
import subprocess
import tarfile

from spark_llm_summarization.experiments.bundles import PREFIX, extract_bundle, verify_bundle
from spark_llm_summarization.experiments.catalog import resolve_study
from spark_llm_summarization.experiments.study import seed_local_campaigns


WORKSPACE = "/home/group6/spark-llm"


def remote(settings, arguments, *, program=None, capture=False):
    """Use the shared SSH alias and leave identity selection to SSH configuration."""
    return subprocess.run(
        [
            "ssh",
            "-o",
            "BatchMode=yes",
            "-o",
            "ConnectTimeout=10",
            settings["SERVER"],
            shlex.join([str(value) for value in arguments]),
        ],
        input=program,
        text=True,
        capture_output=capture,
        check=True,
    )


def _stopped(settings):
    program = """import fcntl,json
from pathlib import Path
for name in ("runs", "checkpoints"):
    for path in (Path("/home/group6/spark-llm") / name).glob("*/control/*.lock"):
        with path.open("a+") as stream:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
for request in Path("/home/group6/spark-llm/runs").glob("*/**/queue/request.json"):
    finish=request.parent/'finish.json'
    if not finish.exists() or not json.loads(finish.read_text()).get('cleanup_complete'):
        raise SystemExit('An allocation needs recovery: '+str(request.parent))
"""
    remote(settings, ["python3", "-"], program=program)


def project_command(root, action, profile, settings, *, spec=""):
    """Deploy tools or move verified bundles, without direct GPU execution."""
    resolved = resolve_study(root, profile, settings)
    tools = settings["REMOTE_CODE"]
    python = settings["REMOTE_PYTHON"]
    if action == "connect":
        subprocess.run(["ssh", settings["SERVER"]], check=True)
        return

    if action == "status":
        paths = [
            f"{WORKSPACE}/checkpoints/{profile.directory}/status.json",
            resolved.remote_study + "/control/execution-status.json",
            resolved.remote_study + "/admission/status.json",
        ]
        program = (
            "from pathlib import Path\n"
            f"for name in {paths!r}:\n"
            "    path = Path(name)\n"
            "    if path.is_file():\n"
            "        print(path.read_text())\n"
            "        break\n"
            "else:\n"
            "    print('{\"state\":\"not_started\"}')\n"
        )
        remote(settings, ["python3", "-"], program=program)
        return

    if action in {"smoke", "freeze"}:
        raise ValueError("Use queued admission checks before measured Nebula execution")

    _stopped(settings)
    if action == "admit":
        source = resolved.remote_study + "/input-shape/source"
        program = (
            "import os,subprocess\nfrom pathlib import Path\n"
            f"study=Path({resolved.remote_study!r})\n"
            "control=study/'control'\ncontrol.mkdir(exist_ok=True)\n"
            "log=control/'admission-launch.log'\n"
            f"source=Path({source!r})\n"
            f"python={settings['STUDY_PYTHON']!r}\n"
            "if (study/'admission/decision.json').exists():\n"
            f"    source=Path({tools!r})\n"
            f"    python={python!r}\n"
            "with log.open('ab') as stream:\n"
            "    process=subprocess.Popen(\n"
            "        [python,str(source/'scripts/admit_nebula.py'),'--study',str(study)],\n"
            "        cwd=source,env=dict(os.environ,PYTHONPATH=str(source/'src'),PYTHONUNBUFFERED='1'),\n"
            "        stdin=subprocess.DEVNULL,stdout=stream,stderr=subprocess.STDOUT,\n"
            "        start_new_session=True)\n"
            "print('Admission controller:',process.pid,'Log:',log)\n"
        )
        remote(settings, ["python3", "-"], program=program)
    elif action == "deploy":
        remote(settings, ["mkdir", "-p", tools])
        subprocess.run(
            [
                "rsync",
                "-az",
                "--exclude=__pycache__",
                "--exclude=local*.toml",
                "--exclude=local*.json",
                "-e",
                "ssh -o BatchMode=yes",
                *[
                    str(Path(root) / name)
                    for name in (
                        "src",
                        "scripts",
                        "configs",
                        "tests",
                        "pyproject.toml",
                        "uv.lock",
                        ".python-version",
                    )
                ],
                settings["SERVER"] + ":" + tools + "/",
            ],
            check=True,
        )
    elif action == "remote-setup":
        remote(settings, ["python3", tools + "/scripts/setup_nebula.py"])
    elif action == "install":
        verify_bundle(spec)
        with tarfile.open(spec, "r:gz") as bundle:
            preparation = json.load(bundle.extractfile(PREFIX + "preparation.json"))

        if preparation["id"] != profile.id:
            raise ValueError("Prepared study identity differs from installation target")

        archive = resolved.remote_study + "-install.tar.gz"
        program = (
            "from pathlib import Path\n"
            f"destination=Path({resolved.remote_study!r})\n"
            f"archive=Path({archive!r})\n"
            "if destination.exists() or archive.exists():\n"
            "    raise SystemExit('Study destination exists; no files replaced')\n"
            "destination.parent.mkdir(parents=True,exist_ok=True)\n"
        )
        remote(settings, ["python3", "-"], program=program)
        for suffix in ("", ".sha256"):
            subprocess.run(
                [
                    "scp",
                    "-o",
                    "BatchMode=yes",
                    str(spec) + suffix,
                    settings["SERVER"] + ":" + archive + suffix,
                ],
                check=True,
            )

        remote(
            settings,
            [
                python,
                tools + "/scripts/bundle_results.py",
                "extract",
                archive,
                "--output",
                resolved.remote_study,
            ],
        )
        record = dict(
            format_version=1,
            id=profile.id,
            preset=preparation["preset"],
            requirements=profile.requirements,
        )
        program = (
            "from pathlib import Path\n"
            f"root=Path({tools!r})\n"
            "path=root/'results/study-instances'/" + repr(profile.id + ".json") + "\n"
            "path.parent.mkdir(parents=True,exist_ok=True)\n"
            f"path.write_text({json.dumps(record)!r})\n"
            "env=root/'.env'\n"
            "if not env.exists():\n"
            f"    env.write_text('LOCAL_STUDIES_ROOT=\"{WORKSPACE}/checkpoints\"\\n')\n"
        )
        remote(settings, ["python3", "-"], program=program)
    elif action == "collect":
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        checkpoint = f"{WORKSPACE}/checkpoints/{profile.directory}"
        selection = remote(settings, ["python3", "-c",
                           f"from pathlib import Path; p=Path({checkpoint!r}); "
                           f"print(str(p) if p.is_dir() else {resolved.remote_study!r})"],
                           capture=True)
        source = selection.stdout.strip()
        remote_archive = resolved.remote_study + f"-checkpoint-{stamp}.tar.gz"
        remote(
            settings,
            [
                python,
                tools + "/scripts/bundle_results.py",
                "create",
                "--source",
                source,
                "--output",
                remote_archive,
            ],
        )
        local = resolved.local_study
        (local / "bundles").mkdir(parents=True, exist_ok=True)
        archive = local / "bundles" / f"{stamp}.tar.gz"
        for suffix in ("", ".sha256"):
            subprocess.run(
                [
                    "scp",
                    "-o",
                    "BatchMode=yes",
                    settings["SERVER"] + ":" + remote_archive + suffix,
                    str(archive) + suffix,
                ],
                check=True,
            )

        verify_bundle(archive)
        evidence = local / "snapshots" / stamp
        evidence.parent.mkdir(exist_ok=True)
        extract_bundle(archive, evidence)
        seed_local_campaigns(local, evidence, inputs=profile.requirements.values())
        pointer = local / "evidence"
        if pointer.is_symlink():
            pointer.unlink()

        pointer.symlink_to(evidence.relative_to(local), target_is_directory=True)
    else:
        raise ValueError(f"Unsupported queued host operation: {action}")


def launch(resolved, settings, args):
    """Start the captured controller on Nebula; SSH need not remain connected."""
    command = [
        settings["REMOTE_CODE"] + "/scripts/study",
        "resume",
        resolved.profile.id,
        "--on-server",
    ]
    if args.analyze:
        command.append("--analyze")

    if args.foreground:
        command.append("--foreground")

    if args.max_hours is not None:
        command.extend(["--max-hours", str(args.max_hours)])

    for identifier in args.retry_run:
        command.extend(["--retry-run", identifier])

    remote(settings, command)
    print(
        f"Server controller launched. ./scripts/study status {resolved.profile.id} --remote"
    )
    return 0
