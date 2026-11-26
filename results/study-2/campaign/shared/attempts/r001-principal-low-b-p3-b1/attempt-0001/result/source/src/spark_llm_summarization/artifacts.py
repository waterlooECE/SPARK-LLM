"""JSON records and content hashes used by execution and experiments."""

from dataclasses import asdict, is_dataclass
import hashlib
from importlib.resources import files
import json
import os
from pathlib import Path
import tempfile
import sys


def json_bytes(value):
    return (
        json.dumps(value, indent=2, sort_keys=True, allow_nan=False) + "\n"
    ).encode()


def digest(data):
    return hashlib.sha256(data).hexdigest()


def file_sha256(path):
    """Hash a file without loading a potentially large trace into memory."""
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def fingerprint(value):
    return digest(json_bytes(value))


def read_json(path):
    return json.loads(Path(path).read_text())


def write_new(path, value):
    """Publish a complete record atomically without replacing an earlier record."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix="." + path.name + "-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(json_bytes(value))

        os.link(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)


def write_json(path, value):
    def encode(item):
        if is_dataclass(item):
            return asdict(item)

        raise TypeError(f"Cannot serialize {type(item)}")

    rendered = json.dumps(value, default=encode, indent=2, allow_nan=False) + "\n"
    with Path(path).open("x", encoding="utf-8") as stream:
        stream.write(rendered)


def save_source_snapshot(output: str | Path) -> None:
    """Retain the actual imported package, including when loaded from Spark's ZIP."""
    destination = Path(output) / "source"
    hashes = {}

    def save(relative, data):
        target = destination / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
        hashes[str(relative)] = hashlib.sha256(data).hexdigest()

    def visit(resource, relative):
        for child in resource.iterdir():
            if child.is_dir() and child.name != "__pycache__":
                visit(child, relative / child.name)
            elif child.name.endswith(".py"):
                save(relative / child.name, child.read_bytes())

    visit(files("spark_llm_summarization"), Path("src/spark_llm_summarization"))
    root = Path(sys.argv[0]).resolve().parent.parent

    for relative in (
        "pyproject.toml",
        "uv.lock",
        ".python-version",
        "scripts/analyze_run.py",
    ):
        path = root / relative

        if path.is_file():
            save(Path(relative), path.read_bytes())

    write_json(Path(output) / "source-hashes.json", hashes)
