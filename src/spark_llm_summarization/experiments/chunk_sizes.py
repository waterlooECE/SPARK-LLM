"""Controlled chunk-size and tensor-batching comparisons from accepted runs."""

from collections import Counter
from copy import deepcopy

from spark_llm_summarization.experiments.sensitivity import (
    index_inference_runs,
    paired_inference_report,
)


KIND = "chunk_size_batching"
INPUT_VOLUME_KIND = "input_volume"
SCALAR_KIND = "scalar_chunk_size"


def _controlled_cells(selected, read):
    """Extract size/width cells while preserving all other workload controls."""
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

    return cells


def validate_chunk_sizes(selected, read):
    """Require one placement policy and a complete size-by-width grid."""
    cells = _controlled_cells(selected, read)
    sizes, widths = (
        sorted({size for size, _ in cells}),
        sorted({width for _, width in cells}),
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


def validate_input_volume(
    selected, read, *, unmatched_batch_widths: list[int] | tuple[int, ...] = ()
) -> tuple[int, list[int]]:
    """Require exact scalar partners except for explicitly unmatched batch widths."""
    cells = _controlled_cells(selected, read)
    short_size = min(size for size, _ in cells)
    widths = sorted(width for size, width in cells if size == short_size)

    if (
        not isinstance(unmatched_batch_widths, (list, tuple))
        or any(
            type(width) is not int or width <= 1 for width in unmatched_batch_widths
        )
        or len(set(unmatched_batch_widths)) != len(unmatched_batch_widths)
        or not set(unmatched_batch_widths) <= set(widths)
    ):
        raise ValueError(
            "Unmatched batch widths must be distinct selected widths above one"
        )

    unmatched = set(unmatched_batch_widths)
    expected = {(short_size, width) for width in widths}
    expected.update(
        (short_size * width, 1) for width in widths if width not in unmatched
    )
    if len(widths) < 2 or widths[0] != 1 or Counter(cells) != Counter(expected):
        raise ValueError(
            "Input-volume comparison needs each short-input width and its equal-token scalar partner, except explicitly unmatched widths"
        )

    return short_size, widths


def validate_scalar_sizes(selected, read):
    """Hold tensor width one while comparing distinct source-length limits."""
    cells = _controlled_cells(selected, read)
    sizes = sorted(size for size, _ in cells)
    if (
        len(sizes) < 2
        or len(set(sizes)) != len(sizes)
        or any(width != 1 for _, width in cells)
    ):
        raise ValueError(
            "Scalar size comparisons need distinct sizes, all at width one"
        )

    return sizes


def scalar_size_reports(plan, rows, read):
    """Compare each scalar length with the smallest declared length within repetitions."""
    conditions = {condition["id"]: condition for condition in plan["conditions"]}
    reports = []
    for group in plan.get("comparisons", []):
        if group["kind"] != SCALAR_KIND:
            continue

        selected = [conditions[identifier] for identifier in group["conditions"]]
        sizes = validate_scalar_sizes(selected, read)
        configs = {condition["id"]: read(condition["config"]) for condition in selected}
        cells = {
            config["chunking"]["max_source_tokens"]: identifier
            for identifier, config in configs.items()
        }
        successful, states = index_inference_runs(rows, configs)
        contrasts = []
        for size in sizes[1:]:
            contrast = paired_inference_report(
                cells[sizes[0]],
                cells[size],
                successful=successful,
                states=states,
                repetitions=plan["repetitions"],
                configs=configs,
            )
            contrasts.append(dict(source_tokens=size, **contrast))

        reports.append(
            dict(
                id=group["id"],
                condition_ids=group["conditions"],
                reference_source_tokens=sizes[0],
                contrasts=contrasts,
                complete=all(contrast["complete"] for contrast in contrasts),
                interpretation="Scalar input-length contrasts with fresh matched controls. Chunking changes inference calls and generated work; timing differences do not establish equivalent output quality. Missing partners supply no contrast.",
            )
        )

    return reports


def input_volume_pairs(
    selected, read, *, unmatched_batch_widths: list[int] | tuple[int, ...] = ()
):
    """Declare both baseline sweeps and equal-token contrasts without duplicates."""
    size, widths = validate_input_volume(
        selected, read, unmatched_batch_widths=unmatched_batch_widths
    )
    cells = {}
    for condition in selected:
        config = read(condition["config"])
        cells[
            config["chunking"]["max_source_tokens"], config["batching"]["chunk_width"]
        ] = condition["id"]

    pairs = []
    for width in widths[1:]:
        short_batch = cells[size, width]
        if width in unmatched_batch_widths:
            pairs.append(("wider_batch", width, cells[size, 1], short_batch))
            continue

        long_input = cells[size * width, 1]
        pairs.extend(
            [
                ("longer_input", size * width, cells[size, 1], long_input),
                ("wider_batch", width, cells[size, 1], short_batch),
                ("equal_source_tokens", size * width, long_input, short_batch),
            ]
        )

    return pairs


def input_volume_reports(plan, rows, read):
    """Compare the two input shapes using matched accepted repetitions only."""
    conditions = {condition["id"]: condition for condition in plan["conditions"]}
    reports = []
    for group in plan.get("comparisons", []):
        if group["kind"] != INPUT_VOLUME_KIND:
            continue

        selected = [conditions[identifier] for identifier in group["conditions"]]
        unmatched = group.get("unmatched_batch_widths", ())
        size, widths = validate_input_volume(
            selected, read, unmatched_batch_widths=unmatched
        )
        configs = {condition["id"]: read(condition["config"]) for condition in selected}
        successful, states = index_inference_runs(rows, configs)
        for repetition in range(1, plan["repetitions"] + 1):
            graphs = {
                run["plan_sha256"]
                for (identifier, rep), run in successful.items()
                if rep == repetition
                and configs[identifier]["chunking"]["max_source_tokens"] == size
            }
            if len(graphs) > 1:
                raise ValueError(
                    "Batch width changed the fixed-short-input processing graph"
                )

        contrasts = []
        for kind, level, baseline, candidate in input_volume_pairs(
            selected, read, unmatched_batch_widths=unmatched
        ):
            contrast = paired_inference_report(
                baseline,
                candidate,
                successful=successful,
                states=states,
                repetitions=plan["repetitions"],
                configs=configs,
            )
            contrasts.append(dict(kind=kind, level=level, **contrast))

        report = dict(
            id=group["id"],
            condition_ids=group["conditions"],
            short_source_tokens=size,
            chunk_widths=widths,
            complete=len(successful) == len(selected) * plan["repetitions"],
            contrasts=contrasts,
            interpretation="Equal nominal source tokens per full call do not imply equal generated work, padding, memory or summary quality. Each speedup divides the named baseline time by candidate time within a repetition. Requested widths may be underfilled; actual histograms and work remain attached. Failed and missing cells supply no timing.",
        )
        if unmatched:
            report["unmatched_batch_widths"] = list(unmatched)
            report["interpretation"] += (
                " Explicitly unmatched widths have only a baseline batching contrast; no equal-source scalar partner is inferred."
            )

        reports.append(report)

    return reports


def input_volume_requirements(plan, read):
    """Name all planned output pairs, including partners with no accepted result."""
    conditions = {condition["id"]: condition for condition in plan["conditions"]}
    pairs = []
    for group in plan.get("comparisons", []):
        if group["kind"] != INPUT_VOLUME_KIND:
            continue

        selected = [conditions[identifier] for identifier in group["conditions"]]
        for _, _, baseline, candidate in input_volume_pairs(
            selected,
            read,
            unmatched_batch_widths=group.get("unmatched_batch_widths", ()),
        ):
            for repetition in range(1, plan["repetitions"] + 1):
                pairs.append(
                    [
                        f"r{repetition:03d}-{baseline}",
                        f"r{repetition:03d}-{candidate}",
                    ]
                )

    if not pairs or len({frozenset(pair) for pair in pairs}) != len(pairs):
        raise ValueError("Declare distinct input-volume comparisons before scoring")

    return dict(
        format_version=1,
        name="input-volume-output-comparisons",
        campaign_id=plan["campaign_id"],
        policy="identical_summary_text",
        comparisons=pairs,
    )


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
