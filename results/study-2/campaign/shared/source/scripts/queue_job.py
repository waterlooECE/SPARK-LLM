"""Inspect or explicitly cancel one retained Nebula allocation on the server."""

import argparse
import json
from pathlib import Path

from spark_llm_summarization.experiments.gpu_queue import cancel_allocation, task_state


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("status", "cancel"))
    parser.add_argument("directory", type=Path, help="The attempt's queue directory")
    args = parser.parse_args()
    if args.action == "cancel":
        print(json.dumps(cancel_allocation(args.directory), indent=2))
        return

    records = {}
    for name in ("submission", "start", "finish"):
        path = args.directory / (name + ".json")
        records[name] = json.loads(path.read_text()) if path.exists() else None

    submission = records["submission"] or {}
    if submission.get("task_id") and records["finish"] is None:
        records["scheduler"] = task_state(submission["task_id"])

    print(json.dumps(records, indent=2))


if __name__ == "__main__":
    main()
