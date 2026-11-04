"""Run a captured detached study session with its inherited ownership lock."""

import argparse
import os

from spark_llm_summarization.experiments.study_session import run_session


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("request")
    parser.add_argument("--lock-fd", type=int, required=True)
    args = parser.parse_args()

    with os.fdopen(args.lock_fd, "a+"):
        return run_session(args.request)


if __name__ == "__main__":
    raise SystemExit(main())
