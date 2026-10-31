"""JSON records and content hashes used by execution and experiments."""

from dataclasses import asdict, is_dataclass
import hashlib
import json
import os
from pathlib import Path
import tempfile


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
