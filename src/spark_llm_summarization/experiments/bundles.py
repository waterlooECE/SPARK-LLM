"""Portable result snapshots with archive and per-file SHA-256 verification."""

from contextlib import ExitStack
import hashlib
import io
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import stat
import tarfile
import tempfile

from spark_llm_summarization.artifacts import file_sha256, json_bytes, read_json
from spark_llm_summarization.experiments.runner import campaign_lock, load_campaign


MANIFEST = "bundle-manifest.json"
PREFIX = "results/"


def _safe_name(name):
    if (
        not isinstance(name, str)
        or not name
        or "\\" in name
        or "\0" in name
        or PurePosixPath(name).is_absolute()
        or ".." in PurePosixPath(name).parts
        or PurePosixPath(name).as_posix() != name
        or name == "."
    ):
        raise ValueError(f"Unsafe bundle path: {name!r}")

    return name


def _signature(info):
    return (
        info.st_dev,
        info.st_ino,
        info.st_mode,
        info.st_size,
        info.st_mtime_ns,
        info.st_ctime_ns,
    )


def result_file_signatures(directory):
    files = {}

    for path in sorted(directory.rglob("*")):
        name = path.relative_to(directory).as_posix()

        if (
            "__pycache__" in path.relative_to(directory).parts
            or path.suffix == ".pyc"
            or path.name == ".runner.lock"
        ):
            continue

        info = path.lstat()

        if stat.S_ISDIR(info.st_mode):
            continue

        if not stat.S_ISREG(info.st_mode):
            raise ValueError(
                f"Result bundles require regular files, without links: {name}"
            )

        files[_safe_name(name)] = _signature(info)

    return files


def _campaign_roots(names):
    return sorted(
        {
            str(PurePosixPath(name).parent)
            for name in names
            if PurePosixPath(name).name == "plan.json"
        }
    )


def _campaign_metadata(directory, names):
    campaigns = {}

    for name in _campaign_roots(names):
        root = directory / name
        metadata = read_json(root / "plan.json")

        if (
            not isinstance(metadata, dict)
            or not isinstance(metadata.get("files"), dict)
            or not isinstance(metadata.get("campaign_id"), str)
            or metadata.get("purpose")
            not in {"development_correctness", "calibration", "benchmark"}
        ):
            raise ValueError(f"Invalid frozen campaign metadata: {name}")

        references = metadata["files"]
        for reference in references:
            _safe_name(reference)

            if str(PurePosixPath(name) / reference) not in names:
                raise ValueError(
                    f"Frozen input missing from bundle inventory: {name}/{reference}"
                )

        plan = load_campaign(root)
        campaigns[name] = dict(campaign_id=plan["campaign_id"], purpose=plan["purpose"])

    return campaigns


def _hash_stream(stream, destination=None):
    checksum, size = hashlib.sha256(), 0
    while block := stream.read(1024 * 1024):
        checksum.update(block)
        size += len(block)

        if destination is not None:
            destination.write(block)

    return dict(sha256=checksum.hexdigest(), size_bytes=size)


def _check_file_set(actual, expected, label):
    missing, unexpected = sorted(set(expected) - set(actual)), sorted(
        set(actual) - set(expected)
    )

    if missing or unexpected:
        raise ValueError(
            f"{label} file set differs: missing={len(missing)} {missing[:5]}, "
            f"unexpected={len(unexpected)} {unexpected[:5]}"
        )


def _check_manifest(manifest):
    if (
        not isinstance(manifest, dict)
        or manifest.get("format_version") != 1
        or manifest.get("kind") != "spark_llm_results_bundle"
    ):
        raise ValueError("Unsupported result bundle format")

    files = manifest.get("files")

    if not isinstance(files, dict) or not files:
        raise ValueError("Bundle has no file inventory")

    for name, record in files.items():
        _safe_name(name)

        if not isinstance(record, dict) or set(record) != {"sha256", "size_bytes"}:
            raise ValueError(f"Invalid bundle file record: {name}")

        checksum = record.get("sha256", "")

        if (
            type(record.get("size_bytes")) is not int
            or record["size_bytes"] < 0
            or not isinstance(checksum, str)
            or len(checksum) != 64
            or any(c not in "0123456789abcdef" for c in checksum)
        ):
            raise ValueError(f"Invalid bundle file record: {name}")

        if any(parent.as_posix() in files for parent in PurePosixPath(name).parents):
            raise ValueError(f"Bundle file is also used as a directory: {name}")

    if not isinstance(manifest.get("campaigns"), dict):
        raise ValueError("Missing campaign metadata")

    if sorted(manifest["campaigns"]) != _campaign_roots(files):
        raise ValueError("Bundle campaign metadata differs from its file inventory")

    return files


def _read_bundle(path, *, destination=None):
    checksum_path = Path(str(path) + ".sha256")
    expected = checksum_path.read_text().strip()

    with path.open("rb") as stream:
        if _hash_stream(stream)["sha256"] != expected:
            raise ValueError("Archive SHA-256 differs from its checksum file")

        stream.seek(0)
        with tarfile.open(fileobj=stream, mode="r:gz") as archive:
            members = {}
            for member in archive.getmembers():
                _safe_name(member.name)

                if not member.isfile() or member.issparse() or member.name in members:
                    raise ValueError(
                        f"Unsupported or duplicate archive entry: {member.name}"
                    )

                members[member.name] = member

            if MANIFEST not in members:
                raise ValueError("Missing bundle manifest")

            with archive.extractfile(members[MANIFEST]) as manifest_stream:
                manifest = json.load(manifest_stream)

            files = _check_manifest(manifest)
            _check_file_set(
                members, {MANIFEST} | {PREFIX + name for name in files}, "Archive"
            )
            for name, record in files.items():
                member = members[PREFIX + name]

                if member.size != record["size_bytes"]:
                    raise ValueError(f"Bundle file size differs: {name}")

                with archive.extractfile(member) as source, ExitStack() as stack:
                    target = None

                    if destination is not None:
                        output = destination / name
                        output.parent.mkdir(parents=True, exist_ok=True)
                        target = stack.enter_context(output.open("xb"))

                    if _hash_stream(source, target) != record:
                        raise ValueError(f"Bundle file checksum differs: {name}")

                if destination is not None:
                    output.chmod(member.mode & 0o777)

    return manifest


def create_bundle(source, output):
    """Snapshot a stopped study/run directory, including every retained attempt."""
    source, output = Path(source).resolve(), Path(output).absolute()
    checksum_path = Path(str(output) + ".sha256")

    if not source.is_dir():
        raise ValueError("Bundle source must be a result directory")

    if output.resolve().is_relative_to(source):
        raise ValueError("Write the bundle outside its source directory")

    if any(path.exists() or path.is_symlink() for path in (output, checksum_path)):
        raise FileExistsError("Bundle output and checksum must both be new files")

    with ExitStack() as locks:
        for name in _campaign_roots(result_file_signatures(source)):
            locks.enter_context(campaign_lock(source / name))

        before = result_file_signatures(source)

        if not before:
            raise ValueError("Result directory contains no files")

        campaigns = _campaign_metadata(source, before)
        output.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(
            prefix=".result-bundle-", dir=output.parent
        ) as temporary:
            staged = Path(temporary) / "bundle.tar.gz"
            files = {}
            with tarfile.open(staged, "w:gz") as archive:
                for name, signature in before.items():
                    with (source / name).open("rb") as stream:
                        if _signature(os.fstat(stream.fileno())) != signature:
                            raise ValueError(
                                f"Result file changed while bundling: {name}"
                            )

                        files[name] = _hash_stream(stream)
                        stream.seek(0)
                        member = tarfile.TarInfo(PREFIX + name)
                        member.size = files[name]["size_bytes"]
                        member.mode = stat.S_IMODE(signature[2]) & 0o777
                        archive.addfile(member, stream)

                manifest = dict(
                    format_version=1,
                    kind="spark_llm_results_bundle",
                    campaigns=campaigns,
                    files=files,
                )
                data = json_bytes(manifest)
                member = tarfile.TarInfo(MANIFEST)
                member.size = len(data)
                archive.addfile(member, io.BytesIO(data))

            Path(str(staged) + ".sha256").write_text(file_sha256(staged) + "\n")
            _read_bundle(staged)

            if result_file_signatures(source) != before:
                raise ValueError(
                    "Result directory changed while bundling; stop writers and try again"
                )

            published = []
            try:
                for original, target in (
                    (staged, output),
                    (Path(str(staged) + ".sha256"), checksum_path),
                ):
                    os.link(original, target)
                    published.append(target)
            except BaseException:
                for path in published:
                    path.unlink()

                raise

    return manifest


def verify_bundle(path, *, directory=None):
    """Verify the archive, every payload, and optionally an extracted copy."""
    manifest = _read_bundle(Path(path))

    if directory is not None:
        directory = Path(directory).resolve()
        actual = result_file_signatures(directory)
        _check_file_set(actual, manifest["files"], "Extracted directory")
        for name, record in manifest["files"].items():
            with (directory / name).open("rb") as stream:
                if _hash_stream(stream) != record:
                    raise ValueError(f"Extracted file checksum differs: {name}")

        if _campaign_metadata(directory, actual) != manifest["campaigns"]:
            raise ValueError("Extracted campaign identity differs from the bundle")

        if result_file_signatures(directory) != actual:
            raise ValueError("Extracted directory changed during verification")

    return manifest


def extract_bundle(path, output):
    """Verify into staging, then copy the snapshot to a new destination."""
    output = Path(output).absolute()

    if output.exists() or output.is_symlink():
        raise FileExistsError("Extraction output must be a new directory")

    output.parent.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(
        prefix=".result-extract-", dir=output.parent
    ) as temporary:
        staged = Path(temporary)
        manifest = _read_bundle(Path(path), destination=staged)

        if _campaign_metadata(staged, manifest["files"]) != manifest["campaigns"]:
            raise ValueError("Extracted campaign identity differs from the bundle")

        output.mkdir()
        try:
            for child in staged.iterdir():
                child.rename(output / child.name)
        except BaseException:
            shutil.rmtree(output)
            raise

    return manifest
