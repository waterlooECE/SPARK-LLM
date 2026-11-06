"""Run the frozen Nebula study's admission checks, without benchmark submissions."""

import argparse
import json
from pathlib import Path

from spark_llm_summarization.experiments.nebula_admission import (
    require_admission,
    run_admission,
)
from spark_llm_summarization.experiments.queue_controller import prepare_queue_controller


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--study", type=Path, required=True)
    args = parser.parse_args()
    if (args.study / "admission/decision.json").exists():
        decision = require_admission(args.study)
    else:
        decision = run_admission(args.study)

    prepare_queue_controller(args.study, Path(__file__).resolve().parents[1])
    print(
        json.dumps(
            dict(ready=decision["ready"], identity=decision["identity"]), indent=2
        )
    )
    raise SystemExit(0 if decision["ready"] else 1)
