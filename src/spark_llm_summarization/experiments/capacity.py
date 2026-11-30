"""Synthetic maximum-context/output capacity diagnostic, separate from job timing."""

import argparse
from functools import partial
from pathlib import Path

from spark_llm_summarization.artifacts import save_source_snapshot, write_json
from spark_llm_summarization.config import load_config, validate_config
from spark_llm_summarization.execution.spark import (
    initialize_worker_pool,
    task_identity,
)
from spark_llm_summarization.models import Chunk


CAPACITY_PROOF_VERSION = 6
CAPACITY_WIDTHS = (1, 2, 4, 6, 8, 12, 15, 16, 24, 32)
_WIDTHS_BY_VERSION = {
    1: (1, 2, 4),
    2: (1, 2, 4, 6, 8, 16),
    3: (1, 2, 4, 6, 8, 12, 16),
    4: (1, 2, 4, 6, 8, 12, 15, 16),
    5: CAPACITY_WIDTHS,
    CAPACITY_PROOF_VERSION: CAPACITY_WIDTHS,
}


def validate_capacity_widths(
    widths: list[int], *, format_version: int = CAPACITY_PROOF_VERSION
) -> None:
    """Require an ordered prefix of the declared proof version's tested ladder."""
    if type(format_version) is not int or format_version not in _WIDTHS_BY_VERSION:
        raise ValueError("Unsupported capacity proof format")

    candidates = _WIDTHS_BY_VERSION[format_version]
    prefixes = [list(candidates[:count]) for count in range(1, len(candidates) + 1)]
    if (
        not isinstance(widths, list)
        or any(type(width) is not int for width in widths)
        or widths not in prefixes
    ):
        ladder = ", ".join(str(width) for width in candidates)
        raise ValueError(f"Capacity widths must be a prefix of {ladder} in order")


def capacity_cases(config: dict, widths: list[int]) -> list[tuple[str, tuple[int, ...]]]:
    """Cover full and left-padded tensors at each configured stage's widths."""
    chunk_limit = config["chunking"]["max_source_tokens"]
    cases = []

    for width in widths:
        cases.append(("chunk_batch", (chunk_limit,) * width))

        if width > 1:
            if chunk_limit < 2:
                raise ValueError("Padded capacity checks require a chunk limit above one")

            lengths = (chunk_limit,) + (chunk_limit // 2,) * (width - 1)
            cases.append(("padded_chunk_batch", lengths))

    merge_limit = config["merge"]["max_source_tokens"]
    merge_width = config.get("batching", {}).get("merge_width", 1)
    cases.append(("longest_merge", (merge_limit,)))

    if merge_width > 1 and merge_width not in widths:
        raise ValueError("Include the configured merge width in the capacity ladder")

    for width in widths:
        if 1 < width <= merge_width:
            cases.append(("longest_merge_batch", (merge_limit,) * width))
            padded = (merge_limit,) + (merge_limit // 2,) * (width - 1)
            cases.append(("padded_merge_batch", padded))

    return cases


def probe(rows, *, config, widths, replicas, output):
    """Retain each worker's progress, including the shape of a failed case."""
    from pyspark import TaskContext
    from spark_llm_summarization.summarization.inference import get_worker_summarizer

    list(rows)
    task = task_identity(TaskContext.get())
    calls, events = [], []
    model = get_worker_summarizer(config, on_measurement=calls.append)

    if (
        model.identity() != replicas[task["host"]]
        or task["pid"] != model.identity()["pid"]
    ):
        raise RuntimeError("Capacity probe lost its initialized model")

    model.on_event = lambda event, fields: events.append(dict(event=event, **fields))
    records = []
    progress = Path(output) / "workers" / f"{task['host']}-{task['pid']}.json"
    current_case = None

    def save_progress(success, **fields):
        temporary = progress.with_suffix(".tmp")
        write_json(
            temporary,
            dict(
                success=success,
                task=task,
                model_identity=model.identity(),
                formatter=model.formatter.description(),
                records=records,
                **fields,
            ),
        )
        temporary.replace(progress)

    try:
        token = model.formatter.encode(" inspection")[0]

        for kind, lengths in capacity_cases(config, widths):
            width = len(lengths)
            current_case = dict(kind=kind, width=width, payload_source_tokens=lengths)
            calls.clear()
            events.clear()
            save_progress(False, current_case=current_case)

            if "merge" in kind:
                model._generate_requests(
                    [(token,) * length for length in lengths],
                    stage="merge",
                    force_output_limit=True,
                )
            else:
                chunks = [
                    Chunk("__capacity__", index, (token,) * length)
                    for index, length in enumerate(lengths)
                ]
                model.summarize_chunks(chunks, force_output_limit=True)

            if len(calls) != width or any(
                call.generated_tokens != model.max_new_tokens for call in calls
            ):
                raise ValueError("Capacity output width/length differs")

            records.append(
                dict(
                    **current_case,
                    measurements=tuple(calls),
                    events=tuple(events),
                )
            )
            save_progress(False, current_case=None)

        save_progress(True, current_case=None)
        yield dict(
            task=task,
            model_identity=model.identity(),
            formatter=model.formatter.description(),
            records=records,
        )
    except Exception as exc:
        save_progress(
            False,
            current_case=current_case,
            error_type=type(exc).__name__,
            error=str(exc),
            measurements=tuple(calls),
            events=tuple(events),
        )
        raise
    finally:
        model.on_event = None
        model.on_measurement = None


def main():
    from pyspark import SparkConf, SparkContext

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True)
    parser.add_argument("--widths", type=int, nargs="+", default=[1, 2])
    parser.add_argument(
        "--chunk-source-tokens",
        type=int,
        help="Override the source chunk limit for this capacity check",
    )
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    config = load_config(args.config)

    if args.chunk_source_tokens is not None:
        config["chunking"]["max_source_tokens"] = args.chunk_source_tokens
        validate_config(config)

    try:
        validate_capacity_widths(args.widths)
    except ValueError as error:
        parser.error(str(error))

    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "workers").mkdir()
    write_json(args.output / "resolved-config.json", config)
    save_source_snapshot(args.output)
    context = None

    try:
        conf = (
            SparkConf()
            .setMaster(config["spark"]["master"])
            .setAppName("spark-llm-batch-capacity")
        )
        conf.set("spark.scheduler.barrier.maxConcurrentTasksCheck.maxFailures", "1")
        context = SparkContext.getOrCreate(conf=conf)
        pool = initialize_worker_pool(context, config)
        replicas = {
            row["task"]["host"]: row["model_identity"] for row in pool["replicas"]
        }
        workers = config["execution"]["gpu_workers"]
        rows = (
            context.parallelize(range(workers), workers)
            .mapPartitions(
                partial(
                    probe,
                    config=config,
                    widths=args.widths,
                    replicas=replicas,
                    output=str(args.output.resolve()),
                ),
            )
            .collect()
        )

        if {row["task"]["host"] for row in rows} != set(replicas) or len(rows) != len(
            replicas
        ):
            raise ValueError("Capacity probe did not reach every allocated GPU")

        write_json(
            args.output / "capacity.json",
            dict(
                success=True,
                format_version=CAPACITY_PROOF_VERSION,
                kind="synthetic_maximum_capacity",
                widths=args.widths,
                worker_pool=pool,
                workers=rows,
                interpretation="Synthetic full and padded chunk and merge tensors with the forced output cap. Separate from natural summarization and job timing.",
            ),
        )
    except Exception as exc:
        write_json(
            args.output / "failure.json", dict(error=str(exc), widths=args.widths)
        )
        raise
    finally:
        if context:
            context.stop()


if __name__ == "__main__":
    main()
