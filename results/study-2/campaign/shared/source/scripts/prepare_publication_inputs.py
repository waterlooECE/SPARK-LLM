"""Prepare compact publication inputs from verified local raw archives."""

import argparse
from pathlib import Path
import sys
import tarfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))


def main():
    from spark_llm_summarization.publication.inputs import prepare_publication_inputs

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output", required=True, type=Path, help="New local directory"
    )
    args = parser.parse_args()

    try:
        manifest = prepare_publication_inputs(ROOT, args.output)
    except (OSError, ValueError, KeyError, tarfile.TarError, EOFError) as exc:
        parser.exit(1, f"Compact publication preparation stopped: {exc}\n")

    print(f"Verified {len(manifest['source_archives'])} raw archives: {args.output}")


if __name__ == "__main__":
    main()
