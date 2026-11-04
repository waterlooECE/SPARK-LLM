"""Review saved GPU pools against capacity proofs without contacting servers."""

import argparse
from pathlib import Path

from spark_llm_summarization.artifacts import write_new
from spark_llm_summarization.experiments.gpu_identity import (
    review_campaign_gpu_identity,
    review_gpu_identity,
)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", type=Path, action="append", default=[])
    parser.add_argument("--capacity-proof", type=Path, action="append", required=True)
    parser.add_argument(
        "--matched-run", type=Path, nargs=2, action="append", default=[]
    )
    parser.add_argument("--prelaunch-config", type=Path)
    parser.add_argument("--prelaunch-worker-pool", type=Path)
    parser.add_argument("--prelaunch-source", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--campaign", type=Path)
    parser.add_argument("--requirements", type=Path)
    args = parser.parse_args()
    prelaunch = (
        args.prelaunch_config,
        args.prelaunch_worker_pool,
        args.prelaunch_source,
    )

    if any(prelaunch) and not all(prelaunch):
        parser.error("Prelaunch checks require config, worker pool and source snapshot")

    if bool(args.campaign) != bool(args.requirements):
        parser.error("Campaign review requires both --campaign and --requirements")

    if args.campaign and (args.run or args.matched_run or any(prelaunch)):
        parser.error("Use campaign review separately from direct run/prelaunch inputs")

    if (
        not args.campaign
        and not args.run
        and not args.matched_run
        and not all(prelaunch)
    ):
        parser.error("Provide --run, --matched-run or all three prelaunch inputs")

    try:
        if args.campaign:
            report = review_campaign_gpu_identity(
                args.campaign, args.requirements, args.capacity_proof
            )
        else:
            report = review_gpu_identity(
                args.run,
                args.capacity_proof,
                matched_pairs=args.matched_run,
                prelaunch=prelaunch if all(prelaunch) else None,
            )
    except (OSError, ValueError, KeyError, TypeError) as error:
        parser.exit(1, f"GPU identity review error: {error}\n")
    write_new(args.output, report)
    identity_status = "matched" if report["physical_identity_success"] else "unverified"
    capacity_status = (
        "proven" if report["capacity_compatibility_success"] else "unproven"
    )
    print(
        f"Physical GPU identity {identity_status}; capacity reuse {capacity_status}: {args.output}"
    )

    if "campaign" in report:
        coverage = report["campaign"]
        print(
            f"Available accepted runs: {coverage['available_runs']}/{coverage['planned_runs']}; "
            f"available partner pairs: {len(coverage['available_pairs'])}/{coverage['planned_pairs']}"
        )

    if not report["success"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
