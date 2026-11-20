"""Freeze the matched 33-run cohort using the current 14B screen's retained source."""

import argparse
from copy import deepcopy
import json
import os
from pathlib import Path
import subprocess
import sys
import tomllib

from spark_llm_summarization.artifacts import (
    file_sha256,
    json_bytes,
    read_json,
    write_new,
)
from spark_llm_summarization.config import load_config
from spark_llm_summarization.experiments.calibration import software_signature
from spark_llm_summarization.experiments.catalog import load_catalog, study_settings
from spark_llm_summarization.experiments.preparation import (
    _write_spec,
    deployment_config,
)
from spark_llm_summarization.experiments.required_comparisons import (
    required_comparisons,
)
from spark_llm_summarization.experiments.runner import load_campaign
from spark_llm_summarization.measurement.summary_validation import read_requirements


ROOT = Path(__file__).resolve().parents[1]


def without_model_name(config):
    result = deepcopy(config)
    for name in ["name", "revision"]:
        result["model"].pop(name)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pilot-screen", type=Path, required=True)
    parser.add_argument("--reference-small", type=Path, required=True)
    parser.add_argument("--reference-large", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--study-id", required=True)
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    screen_plan = read_json(args.pilot_screen / "screen-plan.json")
    group = screen_plan["groups"][0]
    pilot = args.pilot_screen / "groups" / group["id"]
    original = load_campaign(pilot)
    source = (pilot / "source").resolve()

    specification_path = ROOT / "configs/experiments/nebula/input-shape-14b.toml"
    specification = tomllib.loads(specification_path.read_text())
    settings = study_settings(load_catalog(ROOT)["nebula-input-shape-14b"], {})
    base = deployment_config(load_config(ROOT / "configs/nebula-14b.toml"), settings)
    staging = output / "preparation"
    staging.mkdir()
    (staging / "base.json").write_bytes(json_bytes(base))
    specification["base_config"] = str(staging / "base.json")
    for name in ["calibration_manifest", "analysis_plan"]:
        specification[name] = str(
            (specification_path.parent / specification[name]).resolve()
        )
    for condition in specification["conditions"]:
        condition["manifest"] = str(
            (specification_path.parent / condition["manifest"]).resolve()
        )
    _write_spec(staging / "campaign.toml", specification)

    study = output / args.study_id
    command = [
        sys.executable,
        str(source / "scripts/run_experiments.py"),
        "freeze",
        "--spec",
        str(staging / "campaign.toml"),
        "--output",
        str(study / "input-shape"),
    ]
    result = subprocess.run(
        command,
        cwd=source,
        env=dict(
            os.environ, PYTHONPATH=str(source / "src"), PYTHONDONTWRITEBYTECODE="1"
        ),
        capture_output=True,
        text=True,
        check=False,
    )
    (staging / "freeze.log").write_text(result.stdout + result.stderr)
    result.check_returncode()
    campaign = study / "input-shape"
    frozen = load_campaign(campaign)
    if software_signature(frozen["files"]) != software_signature(original["files"]):
        raise ValueError("Preparation did not retain the validated inference source")

    conditions = {row["id"]: row for row in frozen["conditions"]}
    for reference in [args.reference_small, args.reference_large]:
        old_root = reference / "input-shape"
        old = load_campaign(old_root)
        if (
            old["comparisons"] != frozen["comparisons"]
            or old["run_order_seed"] != frozen["run_order_seed"]
        ):
            raise ValueError("The matched comparison/order design changed")
        if {row["id"] for row in old["conditions"]} != set(conditions):
            raise ValueError("The matched condition matrix changed")
        for before in old["conditions"]:
            after = conditions[before["id"]]
            if without_model_name(
                read_json(old_root / before["config"])
            ) != without_model_name(read_json(campaign / after["config"])):
                raise ValueError(f"Matched controls changed: {before['id']}")
            if (
                read_json(old_root / before["manifest"])["documents"]
                != read_json(campaign / after["manifest"])["documents"]
            ):
                raise ValueError(
                    "Ordered source/reference hashes or token counts changed"
                )

    for before in original["conditions"]:
        after = conditions[before["id"]]
        if read_json(pilot / before["config"]) != read_json(campaign / after["config"]):
            raise ValueError("Pilot and benchmark controls differ; reuse is unproven")

    required = required_comparisons(frozen, lambda name: read_json(campaign / name))
    checks = study / "checks"
    checks.mkdir()
    write_new(checks / "input-shape-required-pairs.json", required)
    read_requirements(checks / "input-shape-required-pairs.json", frozen)
    if len(frozen["order"]) != 33 or len(required["comparisons"]) != 45:
        raise ValueError("Expected 33 benchmark runs and 45 output comparisons")

    record = dict(
        format_version=1,
        preset="nebula-input-shape-14b",
        id=args.study_id,
        campaigns={
            "input-shape": dict(
                campaign_id=frozen["campaign_id"],
                runs=33,
                source_specification_sha256=file_sha256(specification_path),
                requirements_sha256=file_sha256(
                    checks / "input-shape-required-pairs.json"
                ),
            )
        },
        gpu_readiness=dict(
            ready=False, reason="Awaiting the bound pilot screen and full admission"
        ),
        retained_inference_source=str(source.resolve()),
        retained_inference_source_matches_pilots=True,
        matched_smaller_model_controls_and_ordered_documents=True,
    )
    write_new(study / "preparation.json", record)
    print(
        json.dumps(
            dict(
                study=str(study),
                campaign_id=frozen["campaign_id"],
                runs=33,
                conditions=11,
                required_output_pairs=45,
            )
        )
    )


if __name__ == "__main__":
    main()
