"""Synthetic maximum-context/output capacity diagnostic, separate from job timing."""

import argparse
from functools import partial
from pathlib import Path

from spark_llm_summarization.artifacts import write_json
from spark_llm_summarization.config import load_config, validate_config
from spark_llm_summarization.execution.pipeline import save_source_snapshot
from spark_llm_summarization.execution.spark import (
    initialize_worker_pool,
    task_identity,
)
from spark_llm_summarization.models import Chunk


def probe(rows, *, config, widths, replicas):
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

    try:
        token = model.formatter.encode(" inspection")[0]

        for width in widths:
            calls.clear()
            events.clear()
            chunks = [
                Chunk(
                    "__capacity__",
                    i,
                    (token,) * config["chunking"]["max_source_tokens"],
                )
                for i in range(width)
            ]
            model.summarize_chunks(chunks, force_output_limit=True)
            if len(calls) != width or any(
                call.generated_tokens != model.max_new_tokens for call in calls
            ):
                raise ValueError("Capacity output width/length differs")
            records.append(
                dict(
                    kind="chunk_batch",
                    width=width,
                    measurements=tuple(calls),
                    events=tuple(events),
                )
            )

        calls.clear()
        events.clear()
        model._generate_payload(
            (token,) * config["merge"]["max_source_tokens"],
            stage="merge",
            force_output_limit=True,
        )
        if len(calls) != 1 or calls[0].generated_tokens != model.max_new_tokens:
            raise ValueError("Merge capacity output differs")

        records.append(
            dict(
                kind="longest_merge",
                width=1,
                measurements=tuple(calls),
                events=tuple(events),
            )
        )
        yield dict(
            task=task,
            model_identity=model.identity(),
            formatter=model.formatter.description(),
            records=records,
        )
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
    if args.widths not in ([1, 2], [1, 2, 4]):
        parser.error(
            "Probe widths 1,2 first; add 4 only after width-two evidence is reviewed"
        )
    args.output.mkdir(parents=True, exist_ok=False)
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
                partial(probe, config=config, widths=args.widths, replicas=replicas),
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
                kind="synthetic_maximum_capacity",
                widths=args.widths,
                worker_pool=pool,
                workers=rows,
                interpretation="Forced output cap, full configured chunks and longest merge. Not natural summarization or job-time evidence.",
            ),
        )
    except Exception as exc:
        write_json(args.output / "failure.json", dict(error=str(exc)))
        raise
    finally:
        if context:
            context.stop()


if __name__ == "__main__":
    main()
