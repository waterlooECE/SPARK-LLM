"""Package maintained project files and a checked report without local runtime data."""

import fnmatch
import gzip
import hashlib
import io
import json
from pathlib import Path, PurePosixPath
import shutil
import subprocess
import tarfile
import tempfile

from spark_llm_summarization.artifacts import file_sha256, json_bytes, read_json


PREFIX = "spark-llm/"
MANIFEST = "submission-manifest.json"
ROOT_FILES = {
    ".env.example",
    ".gitattributes",
    ".gitignore",
    ".python-version",
    "AGENTS.md",
    "Makefile",
    "README.md",
    "pyproject.toml",
    "uv.lock",
}
SOURCE_DIRECTORIES = {
    ".github",
    "configs",
    "docs",
    "evidence",
    "research",
    "scripts",
    "src",
    "tests",
}
LOCAL_DIRECTORIES = {
    ".git",
    ".venv",
    "venv",
    "__pycache__",
    ".ruff_cache",
    ".pytest_cache",
    ".idea",
    ".vscode",
}


def _allowed_file(name: str) -> bool:
    path = PurePosixPath(name)
    if (
        not path.parts
        or path.as_posix() != name
        or path.is_absolute()
        or ".." in path.parts
        or "\\" in name
    ):
        return False

    if any(
        part in LOCAL_DIRECTORIES or part.endswith(".egg-info") for part in path.parts
    ):
        return False

    if path.name == ".DS_Store" or path.name.startswith("~$"):
        return False

    if path.parts[0] == "evidence" and "results" in path.parts[1:]:
        return False

    if path.name != ".env.example" and (
        path.name == ".env"
        or path.name.startswith(".env.")
        or path.suffix in {".key", ".pem", ".pyc", ".pyo"}
    ):
        return False

    if path.parts[0] == "configs" and any(
        fnmatch.fnmatch(path.name, pattern)
        for pattern in ("local*.toml", "local*.json", "*.local.toml")
    ):
        return False

    return (
        name in ROOT_FILES
        or path.parts[0] in SOURCE_DIRECTORIES
        or name in {"data/raw/.gitkeep", "data/processed/.gitkeep"}
    )


def _source_files(root: Path) -> list[str]:
    if not (root / ".git").exists():
        raise ValueError("Create the submission package from a Git checkout")

    result = subprocess.run(
        [
            "git",
            "-C",
            str(root),
            "ls-files",
            "--cached",
            "--others",
            "--exclude-standard",
            "-z",
        ],
        check=True,
        capture_output=True,
    )
    names = sorted({name for name in result.stdout.decode().split("\0") if name})
    deleted_result = subprocess.run(
        ["git", "-C", str(root), "ls-files", "--deleted", "-z"],
        check=True,
        capture_output=True,
    )
    deleted = set(deleted_result.stdout.decode().split("\0"))
    selected = [name for name in names if _allowed_file(name) and name not in deleted]

    for name in selected:
        path = root / name
        if (
            path.is_symlink()
            or not path.is_file()
            or not path.resolve().is_relative_to(root)
        ):
            raise ValueError(f"Package source is missing or unsafe: {name}")

    if not selected:
        raise ValueError("The checkout contains no distributable project files")

    return selected


def _report_files(root: Path, report_build: Path) -> dict[str, Path]:
    receipt = read_json(report_build / "build-manifest.json")
    pdf = report_build / "build/report.pdf"
    inputs = receipt.get("input_files", {})

    if (
        receipt.get("format_version") != 1
        or "docs/report/report.tex" not in inputs
        or receipt.get("pdf_sha256") != file_sha256(pdf)
    ):
        raise ValueError("Report build receipt or PDF is invalid")

    for name, expected in inputs.items():
        path = PurePosixPath(name)
        if path.is_absolute() or ".." in path.parts:
            raise ValueError(f"Unsafe report input: {name}")

        snapshot = report_build / "source" / name
        if snapshot.is_symlink() or file_sha256(snapshot) != expected:
            raise ValueError(f"Report build input changed: {name}")

        if not name.startswith("docs/report/generated/"):
            current = root / name
            if (
                current.is_symlink()
                or not current.is_file()
                or file_sha256(current) != expected
            ):
                raise ValueError(f"Rebuild the report after changing: {name}")

    return {
        "docs/report/report.pdf": pdf,
        "docs/report/build-manifest.json": report_build / "build-manifest.json",
    }


def verify_submission(archive: str | Path) -> dict:
    """Check the archive inventory and every payload hash without extracting files."""
    with tarfile.open(archive, "r:gz") as stream:
        members = stream.getmembers()
        indexed = {member.name: member for member in members}
        if len(indexed) != len(members) or any(not m.isfile() for m in members):
            raise ValueError("Submission contains duplicate or nonregular members")

        manifest_member = indexed.get(PREFIX + MANIFEST)
        if manifest_member is None:
            raise ValueError("Submission manifest is missing")

        manifest = json.load(stream.extractfile(manifest_member))
        if not isinstance(manifest, dict) or manifest.get("format_version") != 1:
            raise ValueError("Submission manifest is invalid")

        files = manifest.get("files", {})
        if not isinstance(files, dict) or not files:
            raise ValueError("Submission manifest is invalid")

        if set(indexed) != {PREFIX + name for name in files} | {PREFIX + MANIFEST}:
            raise ValueError("Submission file inventory differs from its manifest")

        for name, record in files.items():
            if not _allowed_file(name):
                raise ValueError(
                    f"Submission contains a private or generated path: {name}"
                )

            member = indexed[PREFIX + name]
            with stream.extractfile(member) as content:
                checksum = hashlib.file_digest(content, "sha256").hexdigest()

            if (
                checksum != record["sha256"]
                or member.size != record["size_bytes"]
                or member.mode != record["mode"]
            ):
                raise ValueError(f"Submission payload changed: {name}")

    return manifest


def create_submission(root: Path, report_build: Path, output: Path) -> dict:
    """Create a new deterministic archive from current working bytes and a fresh PDF."""
    root, report_build, output = (
        Path(p).resolve() for p in (root, report_build, output)
    )
    if output.exists():
        raise FileExistsError("Submission output must be a new directory")

    if output.is_relative_to(root) and (
        output == root or output.relative_to(root).parts[0] in SOURCE_DIRECTORIES
    ):
        raise ValueError("Write submission output outside the distributed source tree")

    names = _source_files(root)
    sources = {name: root / name for name in names}
    additions = _report_files(root, report_build)
    conflicts = (set(sources) & set(additions)) - {"docs/report/report.pdf"}
    if conflicts:
        raise ValueError("The report build receipt must remain outside Git")

    sources.update(additions)
    initial_hashes = {name: file_sha256(path) for name, path in sources.items()}
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(
        prefix=".submission-", dir=output.parent
    ) as temporary:
        staging = Path(temporary)
        payload, published = staging / "payload", staging / "output"
        published.mkdir()
        records = {}
        for name, source in sorted(sources.items()):
            target = payload / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, target)
            checksum = file_sha256(target)
            if checksum != initial_hashes[name]:
                raise ValueError(f"Package source changed while copying: {name}")

            records[name] = dict(
                sha256=checksum,
                size_bytes=target.stat().st_size,
                mode=0o755 if source.stat().st_mode & 0o111 else 0o644,
            )

        manifest = dict(format_version=1, files=records)
        manifest_bytes = json_bytes(manifest)
        (published / MANIFEST).write_bytes(manifest_bytes)
        archive = published / "submission.tar.gz"
        with archive.open("xb") as raw:
            with gzip.GzipFile(
                filename="", mode="wb", fileobj=raw, mtime=0
            ) as compressed:
                with tarfile.open(fileobj=compressed, mode="w|") as stream:
                    for name, record in records.items():
                        member = tarfile.TarInfo(PREFIX + name)
                        member.size, member.mode = record["size_bytes"], record["mode"]
                        with (payload / name).open("rb") as content:
                            stream.addfile(member, content)

                    member = tarfile.TarInfo(PREFIX + MANIFEST)
                    member.size, member.mode = len(manifest_bytes), 0o644
                    stream.addfile(member, io.BytesIO(manifest_bytes))

        verify_submission(archive)
        if names != _source_files(root) or any(
            file_sha256(source) != initial_hashes[name]
            for name, source in sources.items()
        ):
            raise ValueError("Project files changed while packaging")

        (published / "submission.tar.gz.sha256").write_text(file_sha256(archive) + "\n")
        published.rename(output)

    return manifest
