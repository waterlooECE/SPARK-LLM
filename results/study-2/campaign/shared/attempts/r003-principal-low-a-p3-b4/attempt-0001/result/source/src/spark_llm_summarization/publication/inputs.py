"""Compact publication inputs and their original archive/member identities."""

import hashlib
import json
from pathlib import Path
import re
import shutil
import tempfile

from ..artifacts import file_sha256


DIRECTORY = "evidence/publication-inputs"
PAYLOADS = ("members.json", "diagnostics.json")
INPUT_FILES = tuple(f"{DIRECTORY}/{name}" for name in ("manifest.json", *PAYLOADS))
CAMPAIGNS = {
    "evidence/full-study/principal.tar.gz": 72,
    "evidence/full-study/natural.tar.gz": 12,
    "evidence/execution-policy/campaign.tar.gz": 6,
    "evidence/workload-scaling/campaign.tar.gz": 30,
    "evidence/estimated-compute/campaign.tar.gz": 9,
}
ARCHIVES = (*CAMPAIGNS, "evidence/length-scaling/study.tar.gz")


class PublicationInputs:
    """Check compact payloads without claiming to revalidate absent raw archives."""

    def __init__(self, root: Path, directory: Path | None = None):
        self.root = Path(root)
        directory = directory or self.root / DIRECTORY
        self.manifest = json.loads((directory / "manifest.json").read_text())
        manifest = self.manifest

        if (
            manifest.get("format_version") != 1
            or manifest.get("purpose") != "compact_publication_inputs"
            or set(manifest.get("output_files", {})) != set(PAYLOADS)
            or set(manifest.get("source_archives", {})) != set(ARCHIVES)
            or set(manifest.get("input_files", {}))
            != {"evidence/full-study/study.json"}
        ):
            raise ValueError("Compact publication inputs have an incompatible scope")

        for name, record in manifest["source_archives"].items():
            if (
                not re.fullmatch(r"[a-f0-9]{64}", record.get("sha256", ""))
                or type(record.get("size_bytes")) is not int
                or record["size_bytes"] <= 0
            ):
                raise ValueError(f"Invalid original archive identity: {name}")

        for name, expected in manifest["input_files"].items():
            if file_sha256(self.root / name) != expected:
                raise ValueError(f"Compact publication source changed: {name}")

        payloads = {}
        for name, expected in manifest["output_files"].items():
            path = directory / name
            if path.is_symlink() or file_sha256(path) != expected:
                raise ValueError(f"Compact publication payload changed: {name}")
            payloads[name] = json.loads(path.read_text())

        self.members = payloads["members.json"]
        self.diagnostics = payloads["diagnostics.json"]
        if set(self.members) != set(CAMPAIGNS):
            raise ValueError("Compact publication campaign inventory is incomplete")

        for members in self.members.values():
            for name, record in members.items():
                content = record["content"].encode("utf-8")
                if hashlib.sha256(content).hexdigest() != record["sha256"]:
                    raise ValueError(
                        f"Original publication member checksum differs: {name}"
                    )

        for archive, accepted_count in CAMPAIGNS.items():
            self._check_campaign(archive, accepted_count)

    def _check_campaign(self, archive: str, accepted_count: int) -> None:
        """Require every planned run's acceptance, timing and frozen configuration."""
        members = self.members[archive]
        if "results/plan.json" not in members:
            raise ValueError(f"Compact campaign lacks its frozen plan: {archive}")

        plan = self.member(archive, "results/plan.json")
        planned = {run["run_id"] for run in plan["order"]}
        accepted = [name for name in members if name.endswith("/accepted.json")]
        if (
            len(planned) != accepted_count
            or len(accepted) != accepted_count
            or {Path(name).parts[2] for name in accepted} != planned
        ):
            raise ValueError(
                f"Compact campaign has incomplete accepted runs: {archive}"
            )

        required = {"results/campaign-spec.toml"}
        for condition in plan["conditions"]:
            for field in ("manifest", "assignments", "config"):
                name = "results/" + condition[field]
                required.add(name)
                if members.get(name, {}).get("sha256") != condition[field + "_sha256"]:
                    raise ValueError(f"Compact frozen condition differs: {name}")

        for name in accepted:
            result = Path(name).parent.as_posix()
            required.update(
                f"{result}/{name}" for name in ("timing.json", "resolved-config.json")
            )
            if self.member(archive, name).get("success") is not True:
                raise ValueError(f"Compact acceptance record is unsuccessful: {name}")

        if not required <= members.keys():
            raise ValueError(
                f"Compact campaign lacks required configuration or timing: {archive}"
            )

    def archive_sha256(self, name: str) -> str:
        """Return the original archive identity recorded during raw preparation."""
        return self.manifest["source_archives"][name]["sha256"]

    def member(self, archive: str, member: str) -> dict:
        """Decode a fresh copy of a selected original JSON member."""
        return json.loads(self.members[archive][member]["content"])


def _campaign_members(archive: Path, verified: dict, accepted_count: int) -> dict:
    """Retain frozen conditions and attempt receipts, excluding traces and corpus text."""
    import tarfile

    members = {}
    with tarfile.open(archive) as bundle:
        plan = json.load(bundle.extractfile("results/plan.json"))
        selected = {"results/plan.json", "results/campaign-spec.toml"}
        for condition in plan["conditions"]:
            selected.update(
                "results/" + condition[key]
                for key in ("manifest", "assignments", "config")
            )

        for name in verified["files"]:
            parts = Path(name).parts
            if (
                len(parts) == 4
                and parts[0] == "attempts"
                and parts[-1] in {"request.json", "status.json"}
            ) or (
                len(parts) == 5
                and parts[0] == "attempts"
                and parts[3] == "result"
                and parts[-1]
                in {"resolved-config.json", "accepted.json", "timing.json"}
            ):
                selected.add("results/" + name)

        accepted = 0
        for name in sorted(selected):
            content = bundle.extractfile(name).read()
            expected = verified["files"][name.removeprefix("results/")]["sha256"]
            if hashlib.sha256(content).hexdigest() != expected:
                raise ValueError(
                    f"Publication member changed after raw verification: {name}"
                )

            members[name] = dict(sha256=expected, content=content.decode("utf-8"))
            if name.endswith("/accepted.json"):
                if json.loads(content).get("success") is not True:
                    raise ValueError(f"Invalid retained acceptance record: {name}")
                accepted += 1

        if accepted != accepted_count or len(plan["order"]) != accepted_count:
            raise ValueError(f"Incomplete publication campaign: {archive.name}")

    return members


def prepare_publication_inputs(root: Path, output: Path) -> dict:
    """Derive a new compact set after verifying original bundles and every payload.

    This explicit raw-audit operation is separate from routine publication builds.
    Original JSON member text is retained verbatim; trace diagnostics are derived.
    """
    from ..experiments.bundles import verify_bundle
    from .diagnostics import DiagnosticAssets

    root, output = Path(root).resolve(), Path(output).absolute()
    if output.exists() or output.is_symlink():
        raise FileExistsError("Compact publication output must be a new directory")

    if any(
        output.resolve().is_relative_to(root / name) for name in ("evidence", "docs")
    ):
        raise ValueError(
            "Prepare compact inputs outside retained evidence and documents"
        )

    source = "evidence/full-study/study.json"
    inputs = {source: file_sha256(root / source)}
    producer_files = (
        "scripts/prepare_publication_inputs.py",
        "src/spark_llm_summarization/publication/inputs.py",
        "src/spark_llm_summarization/publication/diagnostics.py",
        "src/spark_llm_summarization/experiments/bundles.py",
    )
    producer = {name: file_sha256(root / name) for name in producer_files}
    archives, members = {}, {}
    for name in ARCHIVES:
        archive = root / name
        checksum = Path(str(archive) + ".sha256").read_text().strip()
        verified = verify_bundle(archive)
        archives[name] = dict(sha256=checksum, size_bytes=archive.stat().st_size)
        if name in CAMPAIGNS:
            members[name] = _campaign_members(archive, verified, CAMPAIGNS[name])

    observations, timelines, seeds = DiagnosticAssets(
        root, output
    ).load_raw_diagnostics()
    diagnostics = dict(
        observations=observations, timelines=timelines, seeds=sorted(seeds)
    )
    if inputs[source] != file_sha256(root / source) or any(
        file_sha256(root / name) != record["sha256"]
        for name, record in archives.items()
    ):
        raise ValueError("Raw publication sources changed during preparation")

    if producer != {name: file_sha256(root / name) for name in producer_files}:
        raise ValueError("Publication preparation source changed during execution")

    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(
        prefix=".publication-inputs-", dir=output.parent
    ) as temporary:
        staged = Path(temporary)
        for name, value in (
            ("members.json", members),
            ("diagnostics.json", diagnostics),
        ):
            (staged / name).write_text(
                json.dumps(value, indent=2, allow_nan=False) + "\n"
            )

        manifest = dict(
            format_version=1,
            purpose="compact_publication_inputs",
            validation_scope="Raw archive SHA-256 and every bundle member verified at preparation",
            source_archives=archives,
            input_files=inputs,
            producer_files=producer,
            output_files={name: file_sha256(staged / name) for name in PAYLOADS},
        )
        (staged / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        PublicationInputs(root, staged)
        shutil.copytree(staged, output)

    return manifest
