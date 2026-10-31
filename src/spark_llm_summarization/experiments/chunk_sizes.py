"""Controlled chunk-size and tensor-batching comparisons from accepted runs."""

from collections import Counter
from copy import deepcopy

from spark_llm_summarization.experiments.sensitivity import (
    index_inference_runs,
    paired_inference_report,
)


KIND = "chunk_size_batching"


def validate_chunk_sizes(selected, read):
    """Require one placement policy and a complete size-by-width grid."""
    controls, cells = [], []

    for condition in selected:
        config = deepcopy(read(condition["config"]))
        execution = config["execution"]

        if (
            execution["partition_policy"] not in {"equal_count", "token_balanced"}
            or execution["partition_policy"] != condition["policy"]
            or execution["gpu_workers"] != condition["gpu_workers"]
            or execution["partitions"] != condition["partitions"]
        ):
            raise ValueError(
                "Chunk-size comparisons require consistent A or B placement controls"
            )

        if (
            execution.get("scheduling_mode", "document_owned") != "document_owned"
            or config["batching"]["formation_wait_ms"] != 0
        ):
            raise ValueError(
                "Chunk-size comparisons use document-owned execution without batch waits"
            )

        size = config["chunking"].pop("max_source_tokens")
        width = config["batching"].pop("chunk_width")

        if any(type(value) is not int or value < 1 for value in (size, width)):
            raise ValueError("Chunk sizes and widths must be positive integers")

        controls.append(config)
        cells.append((size, width))

    if not selected or any(config != controls[0] for config in controls):
        raise ValueError(
            "Chunk-size comparison changes fixed placement/inference controls"
        )

    if (
        len({condition["manifest_sha256"] for condition in selected}) != 1
        or len({condition["assignments_sha256"] for condition in selected}) != 1
    ):
        raise ValueError(
            "Chunk-size comparisons must preserve source manifest and partition membership"
        )

    sizes, widths = sorted({size for size, _ in cells}), sorted(
        {width for _, width in cells}
    )

    if (
        len(sizes) < 2
        or len(widths) != 2
        or widths[0] != 1
        or Counter(cells)
        != Counter((size, width) for size in sizes for width in widths)
    ):
        raise ValueError(
            "Select at least two sizes, each at width one and the same higher batch width"
        )

    return sizes, widths


def chunk_size_reports(plan, rows, read):
    """Keep feasible pairs usable when a larger-size or wider-batch cell fails."""
    conditions = {condition["id"]: condition for condition in plan["conditions"]}
    reports = []

    for group in plan.get("comparisons", []):
        if group["kind"] != KIND:
            continue

        selected = [conditions[identifier] for identifier in group["conditions"]]
        sizes, widths = validate_chunk_sizes(selected, read)
        configs = {condition["id"]: read(condition["config"]) for condition in selected}
        cell_ids = {
            (
                config["chunking"]["max_source_tokens"],
                config["batching"]["chunk_width"],
            ): identifier
            for identifier, config in configs.items()
        }
        successful, states = index_inference_runs(rows, configs)
        for size in sizes:
            for repetition in range(1, plan["repetitions"] + 1):
                graphs = {
                    successful[(cell_ids[size, width], repetition)]["plan_sha256"]
                    for width in widths
                    if (cell_ids[size, width], repetition) in successful
                }

                if len(graphs) > 1:
                    raise ValueError(
                        "Batching changed the processing graph at a fixed chunk size"
                    )

        batching, size_effects = [], []
        for size in sizes:
            report = paired_inference_report(
                cell_ids[size, widths[0]],
                cell_ids[size, widths[1]],
                successful=successful,
                states=states,
                repetitions=plan["repetitions"],
                configs=configs,
            )
            batching.append(dict(chunk_source_tokens=size, **report))

        for width in widths:
            for size in sizes[1:]:
                report = paired_inference_report(
                    cell_ids[sizes[0], width],
                    cell_ids[size, width],
                    successful=successful,
                    states=states,
                    repetitions=plan["repetitions"],
                    configs=configs,
                )
                size_effects.append(
                    dict(
                        chunk_width=width,
                        reference_chunk_source_tokens=sizes[0],
                        candidate_chunk_source_tokens=size,
                        **report,
                    )
                )

        reports.append(
            dict(
                id=group["id"],
                condition_ids=group["conditions"],
                chunk_source_tokens=sizes,
                chunk_widths=widths,
                manifest_sha256=selected[0]["manifest_sha256"],
                assignments_sha256=selected[0]["assignments_sha256"],
                complete=len(successful) == len(selected) * plan["repetitions"],
                batching_by_chunk_size=batching,
                chunk_size_effects=size_effects,
                interpretation="Batching compares the same source-derived graph at each size. Size effects use the smallest declared size as reference and may change chunk/merge calls, generated work and summary quality. Memory peaks and actual batch widths are observed evidence, not proof that larger settings fit. No missing or failed cell supplies a contrast.",
            )
        )

    return reports
