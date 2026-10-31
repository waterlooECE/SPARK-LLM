"""Frozen scalar cost models and compatibility checks shared by screening and policy C."""

from copy import deepcopy
from importlib.resources import files
import math

from spark_llm_summarization.artifacts import digest, fingerprint
from spark_llm_summarization.data.workloads import validate_workload_manifest
from spark_llm_summarization.summarization.merge import build_merge_plan


GENERATION_SOURCES = (
    "models.py",
    "data/tokenization.py",
    "measurement/traces.py",
    "summarization/chunking.py",
    "summarization/prompting.py",
    "summarization/inference.py",
    "summarization/merge.py",
    "summarization/workflow.py",
    "summarization/batching.py",
    "summarization/loading.py",
)


def inference_controls(config):
    sections = (
        "runtime",
        "model",
        "chunking",
        "generation",
        "merge",
        "prompts",
        "cache",
        "batching",
        "startup",
    )
    controls = {name: deepcopy(config[name]) for name in sections}
    controls["cpu_threads"] = config["execution"]["cpu_threads"]
    controls["dataset"] = {
        key: config["dataset"][key] for key in ("name", "config", "split", "revision")
    }

    return controls


def validate_cost_model(model):
    payload = {key: value for key, value in model.items() if key != "model_sha256"}

    if (
        model.get("format_version") != 1
        or model.get("kind") != "scalar_chunk_merge_cost"
        or model.get("model_sha256") != fingerprint(payload)
    ):
        raise ValueError("Cost model is changed or unsupported")

    coefficients = model["coefficients"]

    if set(coefficients) != {
        "chunk_seconds_per_call",
        "merge_seconds_per_call",
        "source_seconds_per_token",
    }:
        raise ValueError("Cost model has unsupported coefficients")

    if any(
        type(value) not in (int, float) or not math.isfinite(value) or value <= 0
        for value in coefficients.values()
    ):
        raise ValueError("Cost coefficients must be finite and positive")

    if type(model["merge_fan_in"]) is not int or model["merge_fan_in"] < 2:
        raise ValueError("Invalid calibrated merge fan-in")


def predicted_seconds(row, coefficients):
    return (
        row["chunk_calls"] * coefficients["chunk_seconds_per_call"]
        + row["merge_calls"] * coefficients["merge_seconds_per_call"]
    )


def source_work(documents, model, *, plans=None):
    rows = []
    size = model["controls"]["chunking"]["max_source_tokens"]

    for document in documents:
        chunks = (document.token_count + size - 1) // size
        plan = build_merge_plan(
            document.document_id,
            chunks,
            fan_in=model["merge_fan_in"],
            max_summary_tokens=model["controls"]["generation"]["max_new_tokens"],
        )

        if plans is not None and plans[document.document_id] != plan:
            raise ValueError(
                "Actual merge graph differs from the calibrated graph budget"
            )

        row = dict(
            document_id=document.document_id,
            source_tokens=document.token_count,
            chunk_calls=chunks,
            merge_calls=len(plan.nodes),
        )
        row["estimated_seconds"] = predicted_seconds(row, model["coefficients"])
        rows.append(row)

    return rows


def validate_policy_evidence(config, manifest, *, require_screened_target=False):
    evidence = config["compute_cost"]
    model, screen = evidence["model"], evidence["screen"]
    validate_cost_model(model)
    validate_workload_manifest(manifest)

    if inference_controls(config) != model["controls"]:
        raise ValueError("Policy C inference controls differ from the fitted model")

    if (
        screen.get("kind") != "compute_cost_screen"
        or screen.get("format_version") != 1
        or screen["model_sha256"] != model["model_sha256"]
    ):
        raise ValueError("Cost screen does not describe this frozen model")

    errors = screen["prediction_errors"]

    if (
        not screen["held_out_mae_improves"]
        or not errors["compute"]["mean_absolute_seconds"]
        < errors["token"]["mean_absolute_seconds"]
    ):
        raise ValueError("Policy C requires a successful held-out prediction screen")

    changed = [
        target
        for target in screen["targets"]
        if not target["same_groups_as_token_balanced"]
    ]

    if not changed:
        raise ValueError("Cost screen did not change token-balanced partition groups")

    if require_screened_target:
        if screen["partition_count"] != config["execution"]["partitions"] or not any(
            target["manifest_sha256"] == fingerprint(manifest) for target in changed
        ):
            raise ValueError(
                "Benchmark policy C must use a screened target and partition count"
            )

    tokenizer = manifest["metadata"]["tokenizer"]

    if manifest["metadata"]["dataset"] != model["controls"]["dataset"] or (
        tokenizer["name"],
        tokenizer["revision"],
    ) != (config["model"]["name"], config["model"]["revision"]):
        raise ValueError("Policy C manifest dataset/tokenizer differs from calibration")

    calibration = model["training_examples"] + screen["residuals"]

    if {row["document_id"] for row in manifest["documents"]} & {
        row["document_id"] for row in calibration
    } or {row["text_sha256"] for row in manifest["documents"]} & {
        row["text_sha256"] for row in calibration
    }:
        raise ValueError(
            "Policy C inputs overlap fit or validation calibration content"
        )

    resources = files("spark_llm_summarization")

    for relative in GENERATION_SOURCES:
        expected = model["software"].get("src/spark_llm_summarization/" + relative)

        if (
            expected is None
            or digest(resources.joinpath(relative).read_bytes()) != expected
        ):
            raise ValueError(f"Calibrated generation source changed: {relative}")

    return model


def validate_cost_hardware(model, pool):
    expected = model["hardware"]

    if not pool.get("allocation"):
        raise ValueError("Missing policy C hardware evidence")

    for worker in pool["allocation"]:
        if worker["environment"].get("errors"):
            raise ValueError("Policy C allocation retained environment errors")

        fields = [
            field.strip() for field in worker["environment"]["nvidia_smi"].split(",")
        ]

        if len(fields) != 4:
            raise ValueError("Missing policy C hardware evidence")

        actual = dict(gpu=fields[0], driver=fields[2], memory_mib=fields[3])

        if actual != expected:
            raise ValueError("Policy C hardware differs from the fitted calibration")
