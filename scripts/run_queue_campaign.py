"""Use a captured queue controller with the campaign's unchanged implementation."""

import argparse
from functools import partial
import importlib.util
import json
from pathlib import Path


def load_controller_module(name: str, path: Path):
    specification = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(specification)
    specification.loader.exec_module(module)
    return module


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("run",))
    parser.add_argument("campaign", type=Path)
    parser.add_argument("--execution-backend", choices=("gpu_submit",), required=True)
    parser.add_argument("--max-runs", type=int, default=1)
    parser.add_argument("--retry-incomplete", action="store_true")
    parser.add_argument("--through-stage")
    parser.add_argument("--run-id")
    parser.add_argument("--deferrals", type=Path)
    parser.add_argument("--check-only", action="store_true")
    args = parser.parse_args()
    if args.max_runs < 1:
        parser.error("--max-runs must be positive")

    campaign = args.campaign.resolve()
    directory = Path(__file__).resolve().parent
    controller = load_controller_module(
        "captured_queue_controller", directory / "queue_controller.py"
    )
    controller.require_queue_controller(campaign.parent)

    from spark_llm_summarization.experiments import runner
    from spark_llm_summarization.experiments.analysis import report_campaign

    frozen_package = campaign / "source/src"
    if not Path(runner.__file__).resolve().is_relative_to(frozen_package):
        raise ValueError(
            "Queue controller must import the campaign's frozen implementation"
        )

    adapter = load_controller_module(
        "captured_queue_adapter", directory / "gpu_queue.py"
    )
    adapter.require_clean_attempts(campaign)
    if args.check_only:
        plan = runner.load_campaign(campaign)
        run = plan["order"][0]
        attempt = campaign / "attempts" / run["run_id"] / "attempt-0001"
        print(
            json.dumps(
                dict(
                    frozen_runner=runner.__file__,
                    first_command=runner.run_command(campaign, plan, run, attempt),
                ),
                indent=2,
            )
        )
        return 0

    executor = partial(
        adapter.queued_executor, supervisor_source=directory / "queued_job.py"
    )
    runner.run_campaign(
        campaign,
        executor=executor,
        max_runs=args.max_runs,
        retry_incomplete=args.retry_incomplete,
        through_stage=args.through_stage,
        run_id=args.run_id,
        deferrals=args.deferrals,
    )
    report = report_campaign(campaign)
    print(json.dumps(dict(complete=report["complete"], runs=report["run_states"])))
    return int(
        any(
            report["run_states"].get(state, 0)
            for state in ("failed", "interrupted", "unfinished", "invalid")
        )
    )


if __name__ == "__main__":
    raise SystemExit(main())
