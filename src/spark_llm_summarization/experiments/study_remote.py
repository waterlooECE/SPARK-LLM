"""Checkpoint operations executed with a campaign's frozen package on the server."""

import json
import os
import socket
import subprocess
import sys
from pathlib import Path
from urllib.request import urlopen


def probe(options):
    """Read GPU ownership and the existing Spark master's allocation state."""
    host = socket.gethostname().split(".")[0]
    record = dict(
        host=host,
        gpu_applications=subprocess.check_output(
            [
                "nvidia-smi",
                "--query-compute-apps=pid,process_name,used_gpu_memory",
                "--format=csv,noheader",
            ],
            text=True,
        ).strip(),
    )
    if host == options["driver_host"].split(".")[0]:
        with urlopen(options["master_ui"] + "/json/", timeout=5) as stream:
            master = json.load(stream)

        record["active_applications"] = [app["id"] for app in master["activeapps"]]
        record["workers"] = [
            dict(
                host=worker["host"],
                state=worker["state"],
                cores_used=worker["coresused"],
            )
            for worker in master["workers"]
        ]

    return record


def run_attempt(root, campaign, plan, options):
    """Run at most one frozen condition and bundle its retained outcome."""
    from spark_llm_summarization.artifacts import file_sha256, read_json
    from spark_llm_summarization.experiments.analysis import report_campaign
    from spark_llm_summarization.experiments.bundles import create_bundle, verify_bundle
    from spark_llm_summarization.experiments.runner import (
        attempt_state,
        attempts_for,
        campaign_lock,
    )

    run = next(run for run in plan["order"] if run["run_id"] == options["run_id"])
    index = run["order_index"] + 1
    prefix = f"{options['campaign']}-{index:03d}-{run['run_id']}"
    prior = attempts_for(campaign, run["run_id"])
    retry = bool(options.get("retry_incomplete"))
    state = attempt_state(prior[-1]) if prior else "pending"
    incomplete = bool(prior) and state != "success"

    if state == "unfinished" and not retry:
        raise ValueError(
            "Review existing incomplete attempts before requesting a retry"
        )

    if not prior or (incomplete and retry):
        arguments = [
            sys.executable,
            str(campaign / "source/scripts/run_experiments.py"),
            "run",
            str(campaign),
            "--max-runs",
            "1",
        ]
        if run.get("stage") is not None:
            arguments.extend(["--through-stage", run["stage"]])

        if incomplete:
            arguments.append("--retry-incomplete")

        environment = dict(
            os.environ,
            PYTHONPATH=str(campaign / "source/src"),
            PYTHONDONTWRITEBYTECODE="1",
        )
        number = len(prior) + 1
        invocation = prefix if number == 1 else prefix + f"-attempt-{number:04d}"
        log = root / "control" / (invocation + "-invocation.log")
        log.parent.mkdir(exist_ok=True)
        with log.open("x") as stream:
            subprocess.run(
                arguments,
                cwd=campaign / "source",
                env=environment,
                stdout=stream,
                stderr=subprocess.STDOUT,
            )

    attempts = attempts_for(campaign, run["run_id"])
    attempt = attempts[-1]
    number = len(attempts)

    if number > 1:
        prefix += f"-attempt-{number:04d}"

    if not (attempt / "status.json").is_file():
        raise ValueError(
            "Attempt has not stopped; inspect its invocation and driver logs"
        )

    with campaign_lock(campaign):
        report = report_campaign(campaign)
        selected = next(row for row in report["runs"] if row["run_id"] == run["run_id"])
        bundles = {}
        retained = ("attempt", attempt) if number == 1 else ("attempts", attempt.parent)
        for kind, source in (retained, ("reports", campaign / "reports")):
            archive = root / "bundles" / (prefix + "-" + kind + ".tar.gz")
            archive.parent.mkdir(exist_ok=True)
            if archive.exists():
                verify_bundle(archive, directory=source)
            else:
                create_bundle(source, archive)

            bundles[kind] = dict(path=str(archive), sha256=file_sha256(archive))

        receipt = dict(
            campaign_id=plan["campaign_id"],
            run_id=run["run_id"],
            index=index,
            state=selected["state"],
            status=read_json(attempt / "status.json"),
            bundles=bundles,
            summary_sha256=file_sha256(campaign / "reports/summary.json"),
        )
        if number > 1:
            receipt["attempt_number"] = number

        return receipt


def main():
    options = json.loads(sys.argv[1])
    if options["operation"] == "probe":
        print(json.dumps(probe(options)))
        return

    root = Path(options["study"])
    campaign = root / options["campaign"]
    sys.path.insert(0, str(campaign / "source/src"))
    from spark_llm_summarization.artifacts import file_sha256
    from spark_llm_summarization.experiments.analysis import summarize_campaign
    from spark_llm_summarization.experiments.bundles import create_bundle, verify_bundle
    from spark_llm_summarization.experiments.runner import load_campaign

    plan = load_campaign(campaign)
    if options.get("campaign_id", plan["campaign_id"]) != plan["campaign_id"]:
        raise ValueError("Server campaign differs from the expected frozen identity")

    report = summarize_campaign(campaign)
    if options["operation"] == "report":
        result = dict(plan=plan, report=report)
    elif options["operation"] == "attempt":
        run = next(run for run in plan["order"] if run["run_id"] == options["run_id"])
        states = {row["run_id"]: row["state"] for row in report["runs"]}
        if any(
            states[row["run_id"]] != "success"
            for row in plan["order"][: run["order_index"]]
        ):
            raise ValueError("An earlier frozen condition is incomplete or invalid")

        result = run_attempt(root, campaign, plan, options)
    elif options["operation"] == "bundle":
        selected = [
            row for row in report["runs"] if row.get("stage") == options.get("stage")
        ]
        if not selected or any(row["state"] != "success" for row in selected):
            raise ValueError("Cannot bundle an incomplete or invalid stage")

        stage = options.get("stage") or "evaluation"
        archive = root / "bundles" / f"{options['campaign']}-{stage}-complete.tar.gz"
        archive.parent.mkdir(exist_ok=True)
        if archive.exists():
            verify_bundle(archive, directory=campaign)
        else:
            create_bundle(campaign, archive)

        result = dict(path=str(archive), sha256=file_sha256(archive))
    else:
        raise ValueError("Unknown study checkpoint operation")

    print(json.dumps(result))


if __name__ == "__main__":
    main()
