"""Install and verify isolated CPU tools and Blackwell worker environments."""

import argparse
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import tomllib


UV_VERSION = "0.12.16"


def run(arguments, environment):
    subprocess.run([str(value) for value in arguments], env=environment, check=True)


def installed_runtime(python: Path, packages: dict) -> dict | None:
    """Read installed versions without requesting a CUDA device."""
    if not python.is_file():
        return None

    program = (
        "import importlib.metadata,json,sys; "
        f"names={list(packages)!r}; "
        "print(json.dumps({'python':sys.version.split()[0],"
        "'packages':{name:importlib.metadata.version(name) for name in names}}))"
    )
    result = subprocess.run(
        [str(python), "-c", program], text=True, capture_output=True
    )
    return json.loads(result.stdout) if result.returncode == 0 else None


def setup(root: Path) -> None:
    """Install only in this workspace; do not load a model or initialize CUDA."""
    tools = root / "tools"
    config = tomllib.loads((tools / "configs/nebula.toml").read_text())
    if root != Path("/home/group6/spark-llm") or not tools.is_dir():
        raise ValueError("Run from the deployed group6 workspace")

    root.mkdir(parents=True, exist_ok=True)
    with (root / "setup.lock").open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        expected = dict(
            python=config["runtime"]["python"], packages=config["runtime"]["packages"]
        )
        actual = installed_runtime(
            root / "worker/venv/bin/python", expected["packages"]
        )
        cpu_packages = {
            name: value
            for name, value in expected["packages"].items()
            if name != "torch"
        }
        cpu = installed_runtime(tools / ".venv/bin/python", cpu_packages)
        if actual == expected and cpu == dict(
            python=expected["python"], packages=cpu_packages
        ):
            print(
                "Pinned environments already match; no packages replaced.", flush=True
            )
            return

        if any((root / "runs").glob("*/**/queue/request.json")):
            raise ValueError(
                "Retained queue attempts exist; review before replacing environments"
            )

        bootstrap = root / "bootstrap"
        environment = dict(
            os.environ,
            PYTHONPATH=str(bootstrap),
            UV_CACHE_DIR=str(root / "assets/uv"),
            UV_PYTHON_INSTALL_DIR=str(root / "assets/python"),
            UV_LINK_MODE="hardlink",
        )
        if not (bootstrap / "uv").is_dir():
            run(
                [
                    sys.executable,
                    "-m",
                    "pip",
                    "install",
                    "--target",
                    bootstrap,
                    f"uv=={UV_VERSION}",
                ],
                environment,
            )

        uv = [sys.executable, "-m", "uv"]
        version = subprocess.check_output(
            [*uv, "--version"], env=environment, text=True
        )
        if version.split()[1] != UV_VERSION:
            raise ValueError("Bootstrap uv does not match the pinned version")

        for destination, worker in (
            (tools / ".venv", False),
            (root / "worker/venv", True),
        ):
            selected = dict(environment, UV_PROJECT_ENVIRONMENT=str(destination))
            run(
                [
                    *uv,
                    "sync",
                    "--project",
                    tools,
                    "--frozen",
                    "--python",
                    config["runtime"]["python"],
                    "--extra",
                    "data",
                    "--extra",
                    "evaluation",
                    "--extra",
                    "analysis",
                ],
                selected,
            )
            if worker:
                run(
                    [
                        *uv,
                        "--no-config",
                        "pip",
                        "install",
                        "--python",
                        destination / "bin/python",
                        "--index-url",
                        "https://download.pytorch.org/whl/cu128",
                        "torch==" + config["runtime"]["packages"]["torch"],
                    ],
                    selected,
                )

        worker_python = root / "worker/venv/bin/python"
        program = (
            "import importlib.metadata,json,sys; "
            f"names={list(config['runtime']['packages'])!r}; "
            "print(json.dumps({'python':sys.version.split()[0],"
            "'packages':{name:importlib.metadata.version(name) for name in names}}))"
        )
        actual = json.loads(
            subprocess.check_output([str(worker_python), "-c", program], text=True)
        )
        if actual != dict(
            python=config["runtime"]["python"], packages=config["runtime"]["packages"]
        ):
            raise ValueError(f"Installed runtime differs from configuration: {actual}")

        receipt = dict(uv=UV_VERSION, **actual)
        (root / "runtime.json").write_text(json.dumps(receipt, indent=2) + "\n")
        print(json.dumps(receipt, indent=2), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("/home/group6/spark-llm"))
    setup(parser.parse_args().root)
