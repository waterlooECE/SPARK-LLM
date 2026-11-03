"""Replay fresh natural workloads from the pinned index and retained exclusions."""

import argparse
import hashlib
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))


def _original_json(
    directory: Path, member: str, inventory: dict, sources: dict
) -> dict:
    original = directory / "original"
    path = original / member
    if (
        not path.resolve().is_relative_to(original.resolve())
        or path.is_symlink()
        or not path.is_file()
    ):
        raise ValueError(f"Missing or changed original workload input: {path}")

    content = path.read_bytes()
    if hashlib.sha256(content).hexdigest() != inventory.get(member):
        raise ValueError(f"Changed original workload checksum: {path}")

    sources[path.relative_to(ROOT).as_posix()] = inventory[member]
    return json.loads(content)


def _cohort_workloads(name: str, sources: dict) -> list[dict]:
    from spark_llm_summarization.artifacts import file_sha256

    directory = ROOT / "evidence" / name
    manifest_path = directory / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    sources[manifest_path.relative_to(ROOT).as_posix()] = file_sha256(manifest_path)
    inventory = manifest["original_members"]
    plan = _original_json(directory, "plan.json", inventory, sources)
    workloads = {}
    for condition in plan["conditions"]:
        member = condition["manifest"]
        if inventory.get(member) != condition["manifest_sha256"]:
            raise ValueError(f"Frozen condition and workload checksum differ: {name}")

        workloads[member] = _original_json(directory, member, inventory, sources)

    return list(workloads.values())


def retained_exclusion_inputs() -> tuple[list[dict], list[dict], dict]:
    """Recover benchmark membership and calibration guards from checked originals."""
    from spark_llm_summarization.artifacts import file_sha256
    from spark_llm_summarization.publication.inputs import (
        INPUT_FILES,
        PublicationInputs,
    )

    inputs = PublicationInputs(ROOT)
    sources = {name: file_sha256(ROOT / name) for name in INPUT_FILES}
    sources["evidence/full-study/study.json"] = file_sha256(
        ROOT / "evidence/full-study/study.json"
    )
    benchmarks = []
    for archive in inputs.members:
        plan = inputs.member(archive, "results/plan.json")
        names = dict.fromkeys(condition["manifest"] for condition in plan["conditions"])
        benchmarks.extend(inputs.member(archive, "results/" + name) for name in names)

    for name in ("chunk-size-benchmark", "input-shape-benchmark"):
        benchmarks.extend(_cohort_workloads(name, sources))

    calibrations = _cohort_workloads("input-volume-calibration", sources)
    return benchmarks, calibrations, sources


def main() -> None:
    from spark_llm_summarization.artifacts import file_sha256, write_new
    from spark_llm_summarization.data.source_selection import replay_fresh_workloads

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--index", type=Path, required=True)
    parser.add_argument(
        "--manifests",
        type=Path,
        nargs="+",
        default=[
            ROOT / f"configs/workloads/af/af{number:02}.json" for number in (1, 2, 3)
        ],
    )
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    if args.output.exists():
        parser.error("Output must be a new file")

    if len({path.stem for path in args.manifests}) != len(args.manifests):
        parser.error("Workload filenames must have distinct names")

    benchmarks, calibrations, sources = retained_exclusion_inputs()
    guard = ROOT / "configs/workloads/af/calibration-source-guard.json"
    inputs = [args.index, guard, *args.manifests]
    hashes = {path: file_sha256(path) for path in inputs}
    manifests = {path.stem: json.loads(path.read_text()) for path in args.manifests}
    report = replay_fresh_workloads(
        args.index.read_bytes(),
        manifests,
        json.loads(guard.read_text()),
        benchmarks,
        calibrations,
    )
    report["input_sha256"] = dict(
        sources,
        **{str(path): digest for path, digest in hashes.items()},
    )
    for path, expected in hashes.items():
        if file_sha256(path) != expected:
            raise ValueError(f"Selection input changed during replay: {path}")

    for name, expected in sources.items():
        if file_sha256(ROOT / name) != expected:
            raise ValueError(f"Retained exclusion input changed during replay: {name}")

    write_new(args.output, report)
    print(
        json.dumps(
            dict(
                workloads=list(manifests),
                eligible_sources=report["exclusions"]["eligible_document_count"],
                distinct_selected_sources=report["distinct_selected_sources"],
                pairwise_source_overlap=report["pairwise_source_overlap"],
                output=str(args.output),
            ),
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
