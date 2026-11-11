"""Account storage budgets for filesystems that do not expose NFS quotas."""

import math
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import json
import time


class StorageUnavailable(OSError):
    """An account measurement failed; do not infer that space is available."""


def copy_file_atomic(source: Path, destination: Path) -> None:
    """Replace a working copy only after all source bytes are written and synced."""
    fd, temporary = tempfile.mkstemp(prefix=".copy-", dir=destination.parent)
    try:
        with os.fdopen(fd, "wb") as output, source.open("rb") as incoming:
            shutil.copyfileobj(incoming, output)
            output.flush()
            os.fsync(output.fileno())

        os.replace(temporary, destination)
    finally:
        Path(temporary).unlink(missing_ok=True)


def account_policy(path: Path) -> dict | None:
    """Find a study's explicit account budget outside its frozen campaign."""
    path = Path(path).resolve()
    for parent in (path, *path.parents):
        policy = parent / "control/storage-policy.json"
        if policy.is_file():
            value = json.loads(policy.read_text())
            root = Path(value["account_root"]).resolve()
            limit = value["budget_bytes"]
            if (
                policy.is_symlink()
                or not path.is_relative_to(root)
                or type(limit) is not int
                or limit <= 0
            ):
                raise ValueError("Invalid account storage policy")

            return value

    return None


def available_bytes(path: Path) -> int:
    """Use the tighter filesystem or configured account budget, failing closed.

    The budget is an operational ceiling, not a discovered server quota. It must
    be chosen below the account limit when the NFS server cannot report quotas.
    du counts allocated blocks and counts hard-linked files only once.
    """
    path = Path(path).resolve()
    free = shutil.disk_usage(path).free
    policy = account_policy(path)
    if policy is None:
        return free

    for attempt in range(3):
        try:
            result = subprocess.run(
                ["du", "-sk", policy["account_root"]],
                capture_output=True,
                text=True,
                timeout=45,
                check=True,
                env=dict(os.environ, LC_ALL="C"),
            )
            used = int(result.stdout.split()[0]) * 1024
            break
        except (OSError, subprocess.SubprocessError, ValueError, IndexError) as error:
            if attempt == 2:
                raise StorageUnavailable(
                    "Cannot measure account storage; admission must wait"
                ) from error

            time.sleep(0.1)

    return min(free, max(0, policy["budget_bytes"] - used))


def require_writable(path: Path) -> None:
    """Detect write, inode and quota failures before admitting another GPU job."""
    fd, name = tempfile.mkstemp(prefix=".storage-probe-", dir=path)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(b"\0" * (1024 * 1024))
            stream.flush()
            os.fsync(stream.fileno())
    finally:
        Path(name).unlink(missing_ok=True)


def configure_account_storage(studies, root, budget_gib):
    """Bind a private account budget to each controller and original study."""
    from spark_llm_summarization.artifacts import read_json, write_new

    if root is None and budget_gib is None:
        return

    if root is None or budget_gib is None:
        raise ValueError("Account storage needs both a root and a positive budget")

    budget = float(budget_gib)
    if not math.isfinite(budget) or budget <= 0:
        raise ValueError("Account storage budget must be positive finite GiB")

    root = Path(root).resolve()
    value = dict(account_root=str(root), budget_bytes=int(budget * 2**30))
    for study in studies:
        study = Path(study).resolve()
        if not study.is_relative_to(root):
            raise ValueError("Results must stay inside the account storage root")

        target = study / "control/storage-policy.json"
        if target.exists():
            if target.is_symlink() or read_json(target) != value:
                raise ValueError("Existing account storage policy differs")
        else:
            write_new(target, value)
