"""Create or verify the checked half-size workloads used by the remaining studies."""

import argparse
from pathlib import Path

from spark_llm_summarization.artifacts import digest, file_sha256, json_bytes
from spark_llm_summarization.data.reduced_workloads import build_reduced_workloads


ROOT = Path(__file__).resolve().parents[1]
PARENTS = {
    **{
        profile: f"configs/workloads/large/{profile}-1000.json"
        for profile in ("low", "moderate", "high")
    },
    "natural": "configs/workloads/af/af01.json",
    "weak": "configs/workloads/large/weak-3000.json",
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output", type=Path, default=ROOT / "configs/workloads/reduced-500"
    )
    parser.add_argument(
        "--verify", action="store_true", help="Replay and compare without writing"
    )
    args = parser.parse_args()
    parents = {name: (ROOT / path).read_bytes() for name, path in PARENTS.items()}
    manifests, report = build_reduced_workloads(parents)
    payloads = {name: json_bytes(manifest) for name, manifest in manifests.items()}
    report.update(
        inputs={path: digest(parents[name]) for name, path in PARENTS.items()},
        implementation_sha256={
            name: file_sha256(ROOT / name)
            for name in (
                "scripts/reduce_workloads.py",
                "src/spark_llm_summarization/data/reduced_workloads.py",
                "src/spark_llm_summarization/data/workload_manifest.py",
                "src/spark_llm_summarization/summarization/merge.py",
                ".python-version",
            )
        },
        files={
            name: dict(
                sha256=digest(payload),
                size_bytes=len(payload),
                statistics=manifests[name]["statistics"],
            )
            for name, payload in payloads.items()
        },
    )
    payloads["selection.json"] = json_bytes(report)
    if args.verify:
        for name, expected in payloads.items():
            if (args.output / name).read_bytes() != expected:
                raise ValueError(f"Reduced-workload replay differs: {name}")
    else:
        args.output.mkdir(parents=True, exist_ok=False)
        for name, content in payloads.items():
            with (args.output / name).open("xb") as output:
                output.write(content)

    print("REDUCED_WORKLOADS_VERIFIED" if args.verify else "REDUCED_WORKLOADS_CREATED")
    print(args.output)
    for name, manifest in manifests.items():
        stats = manifest["statistics"]
        print(
            f"{name}: {stats['document_count']} reports, {stats['total_source_tokens']} tokens"
        )


if __name__ == "__main__":
    main()
