"""Matched weight-format and batch-width comparisons with fixed source work."""

from collections import Counter
from copy import deepcopy

from spark_llm_summarization.config import QUANTIZATION_PACKAGES
from spark_llm_summarization.experiments.sensitivity import (
    index_inference_runs,
    paired_inference_report,
)


KIND = "quantization_batching"


def validate_quantization(selected, read):
    """Preserve one placement policy; compare formats at common batch widths."""
    controls, cells = [], []

    for condition in selected:
        config = deepcopy(read(condition["config"]))
        execution = config["execution"]

        if (
            execution["partition_policy"] not in {"equal_count", "token_balanced"}
            or execution["partition_policy"] != condition["policy"]
            or execution["gpu_workers"] != condition["gpu_workers"]
            or execution["partitions"] != condition["partitions"]
            or execution.get("scheduling_mode", "document_owned") != "document_owned"
            or config["batching"]["formation_wait_ms"] != 0
        ):
            raise ValueError(
                "Quantization comparisons require fixed A or B document-owned execution without waits"
            )

        if any(
            config["runtime"]["packages"].get(name) != version
            for name, version in QUANTIZATION_PACKAGES.items()
        ):
            raise ValueError(
                "Both weight formats must declare the same pinned quantization environment"
            )

        weights = config["model"].pop("weight_format", "fp16")
        width = config["batching"].pop("chunk_width")

        if weights not in {"fp16", "nf4"} or type(width) is not int or width < 1:
            raise ValueError("Unsupported quantization format or batch width")

        controls.append(config)
        cells.append((weights, width))

    if not selected or any(config != controls[0] for config in controls):
        raise ValueError(
            "Quantization comparison changes fixed source/inference controls"
        )

    if (
        len({condition["manifest_sha256"] for condition in selected}) != 1
        or len({condition["assignments_sha256"] for condition in selected}) != 1
    ):
        raise ValueError(
            "Quantization comparisons must preserve source manifest and partition membership"
        )

    widths = {
        weights: sorted(width for candidate, width in cells if candidate == weights)
        for weights in ("fp16", "nf4")
    }
    common = sorted(set(widths["fp16"]) & set(widths["nf4"]))

    if (
        any(count != 1 for count in Counter(cells).values())
        or len(common) < 2
        or common[0] != 1
    ):
        raise ValueError(
            "Select FP16/NF4 at width one and at least one common higher width; extra widths may differ"
        )

    return widths, common


def quantization_reports(plan, rows, read):
    conditions = {condition["id"]: condition for condition in plan["conditions"]}
    reports = []

    for group in plan.get("comparisons", []):
        if group["kind"] != KIND:
            continue

        selected = [conditions[identifier] for identifier in group["conditions"]]
        widths, common = validate_quantization(selected, read)
        configs = {condition["id"]: read(condition["config"]) for condition in selected}
        ids = {
            (
                config["model"].get("weight_format", "fp16"),
                config["batching"]["chunk_width"],
            ): identifier
            for identifier, config in configs.items()
        }
        successful, states = index_inference_runs(rows, configs)
        for repetition in range(1, plan["repetitions"] + 1):
            if (
                len(
                    {
                        row["plan_sha256"]
                        for (_, rep), row in successful.items()
                        if rep == repetition
                    }
                )
                > 1
            ):
                raise ValueError(
                    "Quantization comparison changed the source-derived processing graph"
                )

        args = dict(
            successful=successful,
            states=states,
            repetitions=plan["repetitions"],
            configs=configs,
        )

        effects = [
            dict(
                chunk_width=width,
                **paired_inference_report(
                    ids["fp16", width], ids["nf4", width], **args
                ),
            )
            for width in common
        ]
        batching = [
            dict(
                weight_format=weights,
                chunk_width=width,
                **paired_inference_report(ids[weights, 1], ids[weights, width], **args),
            )
            for weights in ("fp16", "nf4")
            for width in widths[weights]
            if width != 1
        ]
        reports.append(
            dict(
                id=group["id"],
                condition_ids=group["conditions"],
                chunk_widths=widths,
                common_chunk_widths=common,
                complete=len(successful) == len(selected) * plan["repetitions"],
                weight_format_effects=effects,
                batching_by_weight_format=batching,
                interpretation="Common-width contrasts change weight format only. Within-format contrasts change batch width only. Wider NF4-only cells do not supply a pure weight-format contrast. Retain actual batching, generated work, memory, quality and pending human-review status; lower weight memory does not establish higher complete-job throughput.",
            )
        )

    return reports
