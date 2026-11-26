"""Create, verify or extract portable result bundles without GPU work."""

import argparse
import json
import tarfile

from spark_llm_summarization.experiments.bundles import (
    create_bundle,
    extract_bundle,
    verify_bundle,
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    create = commands.add_parser(
        "create", help="Snapshot a stopped campaign or study directory"
    )
    create.add_argument("--source", required=True)
    create.add_argument("--output", required=True)
    verify = commands.add_parser("verify", help="Verify archive and payload checksums")
    verify.add_argument("bundle")
    verify.add_argument(
        "--directory", help="Also compare an extracted directory with the snapshot"
    )
    extract = commands.add_parser(
        "extract", help="Verify and extract to a new directory"
    )
    extract.add_argument("bundle")
    extract.add_argument("--output", required=True)
    args = parser.parse_args()

    try:
        if args.command == "create":
            manifest = create_bundle(args.source, args.output)
        elif args.command == "verify":
            manifest = verify_bundle(args.bundle, directory=args.directory)
        else:
            manifest = extract_bundle(args.bundle, args.output)
    except (OSError, ValueError, RuntimeError, tarfile.TarError, EOFError) as exc:
        parser.exit(1, f"Result bundle error: {exc}\n")

    print(
        json.dumps(
            dict(
                success=True,
                file_count=len(manifest["files"]),
                total_bytes=sum(
                    row["size_bytes"] for row in manifest["files"].values()
                ),
                campaigns=manifest["campaigns"],
            ),
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
