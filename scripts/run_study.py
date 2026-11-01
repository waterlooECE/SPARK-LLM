"""Continue all frozen study stages with a verified local checkpoint after each run."""

import argparse
import json
import os
import shutil
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

from spark_llm_summarization.artifacts import (
    file_sha256,
    json_bytes,
    read_json,
    save_source_snapshot,
)
from spark_llm_summarization.experiments.study import (
    StudySSH,
    frozen_report,
    run_study,
    stage_sequence,
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--local-study", type=Path, required=True)
    parser.add_argument("--remote-study", required=True)
    parser.add_argument("--server", required=True)
    parser.add_argument("--remote-python", required=True)
    parser.add_argument("--ssh-key")
    parser.add_argument(
        "--retry-run",
        action="append",
        default=[],
        metavar="RUN_ID",
        help="Explicitly retry a reviewed incomplete run; repeat for additional runs",
    )
    parser.add_argument(
        "--campaigns",
        nargs="+",
        default=["principal", "natural"],
        help="Frozen campaign directory names, in execution order",
    )
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--preview", action="store_true")
    modes.add_argument("--background", action="store_true")
    args = parser.parse_args()
    study = args.local_study.resolve()

    if args.preview:
        stages = []
        reports = {}
        for selected in stage_sequence(study, args.campaigns):
            campaign = selected["campaign"]
            if campaign not in reports:
                reports[campaign] = frozen_report(study, campaign)["report"]

            states = {run["run_id"]: run["state"] for run in reports[campaign]["runs"]}
            stages.append(
                dict(
                    campaign=campaign,
                    stage=selected["stage"] or campaign,
                    target=len(selected["runs"]),
                    states={
                        state: sum(
                            states[run["run_id"]] == state for run in selected["runs"]
                        )
                        for state in sorted(set(states.values()))
                    },
                )
            )
        print(json.dumps(stages, indent=2))
        return

    if args.background:
        batch = (
            study
            / "control"
            / (
                "batch-"
                + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
                + "-"
                + str(os.getpid())
            )
        )
        batch.mkdir(parents=True)
        save_source_snapshot(batch)
        script = batch / "source/scripts/run_study.py"
        script.parent.mkdir(exist_ok=True)
        shutil.copyfile(__file__, script)
        hashes = read_json(batch / "source-hashes.json")
        hashes["scripts/run_study.py"] = file_sha256(script)
        (batch / "source-hashes.json").write_bytes(json_bytes(hashes))

        command = [
            sys.executable,
            str(script),
            *[argument for argument in sys.argv[1:] if argument != "--background"],
        ]
        if Path("/usr/bin/caffeinate").is_file():
            command = ["/usr/bin/caffeinate", "-i", *command]

        environment = dict(
            os.environ,
            PYTHONPATH=str(batch / "source/src"),
            PYTHONDONTWRITEBYTECODE="1",
            PYTHONUNBUFFERED="1",
        )
        log = batch / "batch.log"
        with log.open("x") as stream:
            process = subprocess.Popen(
                command,
                cwd=Path.cwd(),
                env=environment,
                stdin=subprocess.DEVNULL,
                stdout=stream,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        (study / "control/launcher.pid").write_text(str(process.pid) + "\n")
        print(json.dumps(dict(launcher_pid=process.pid, log=str(log)), indent=2))
        return

    transport = StudySSH(
        args.server, args.remote_study, args.remote_python, args.ssh_key
    )
    run_study(study, transport, campaigns=args.campaigns, retry_runs=args.retry_run)


if __name__ == "__main__":
    main()
