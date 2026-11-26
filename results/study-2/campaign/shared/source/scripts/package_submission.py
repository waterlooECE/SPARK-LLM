"""Create or verify a project archive with its maintained publications and evidence."""

import argparse
import json
from pathlib import Path
import subprocess
import tarfile

from spark_llm_summarization.submission import create_submission, verify_submission


ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    create = commands.add_parser("create")
    create.add_argument("--report-build", type=Path, required=True)
    create.add_argument("--output", type=Path, required=True)
    verify = commands.add_parser("verify")
    verify.add_argument("archive", type=Path)
    args = parser.parse_args()

    try:
        if args.command == "create":
            manifest = create_submission(ROOT, args.report_build, args.output)
        else:
            manifest = verify_submission(args.archive)
    except (
        OSError,
        ValueError,
        KeyError,
        TypeError,
        EOFError,
        tarfile.TarError,
        subprocess.CalledProcessError,
    ) as exc:
        parser.exit(1, f"Submission package error: {exc}\n")

    print(json.dumps(dict(success=True, files=len(manifest["files"])), indent=2))


if __name__ == "__main__":
    main()
