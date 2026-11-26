"""Work and resource context for offline complete-job performance reporting."""

import math
import statistics

from spark_llm_summarization.experiments.sensitivity import chunk_batch_evidence


METRIC_DEFINITIONS = {
    "complete_job_seconds": (
        "Complete-job wall seconds, including preparation through accepted output; "
        "excludes Spark shutdown and offline scoring"
    ),
    "documents_per_second": "Accepted documents / complete-job wall seconds",
    "source_tokens_per_second": "Original source tokens / complete-job wall seconds",
    "documents_per_allocated_gpu_hour": (
        "3600 * accepted documents / (allocated GPUs * complete-job wall seconds)"
    ),
    "generated_tokens_per_second": (
        "All chunk and merge generated tokens / complete-job wall seconds"
    ),
    "generated_tokens_per_allocated_gpu_second": (
        "All generated tokens / (allocated GPUs * complete-job wall seconds)"
    ),
    "physical_chunk_batches": "Number of chunk batches, excluding scalar merges",
    "achieved_max_chunk_width": "Largest observed physical chunk batch width",
    "mean_chunk_batch_width": "Logical chunk calls / physical chunk batches",
    "full_chunk_batch_percent": (
        "100 * chunk batches at requested width / physical chunk batches"
    ),
    "partial_chunk_batches": "Chunk batches below the requested width",
    "chunk_batch_histogram": (
        "Physical chunk batch counts by actual width; scalar merges are excluded"
    ),
    "padding_input_slot_percent": (
        "100 * chunk padding tokens / (chunk input tokens + chunk padding tokens)"
    ),
    "inactive_generation_slot_percent": (
        "100 * chunk inactive EOS slots / (chunk generated tokens + inactive EOS slots)"
    ),
    "summed_chunk_generation_seconds": (
        "Sum across hosts of the union of observed chunk GPU intervals; not wall time"
    ),
    "chunk_requests_per_generation_second": (
        "Logical chunk calls / summed chunk GPU interval seconds"
    ),
    "chunk_generated_tokens_per_generation_second": (
        "Chunk generated tokens / summed chunk GPU interval seconds"
    ),
    "chunk_generated_tokens": "Generated tokens from logical chunk calls",
    "merge_generated_tokens": "Generated tokens from logical merge calls",
    "peak_sampled_device_memory_bytes": (
        "Maximum sampled whole-device memory use across workers, in bytes"
    ),
    "pytorch_peak_allocated_bytes": (
        "Maximum recorded PyTorch allocated-memory peak across workers, in bytes"
    ),
    "pytorch_peak_reserved_bytes": (
        "Maximum recorded PyTorch reserved-memory peak across workers, in bytes"
    ),
    "average_worker_drain_seconds": (
        "Mean worker last-task-finish gap to the final task finish; not GPU idle time"
    ),
    "final_worker_only_seconds": (
        "Second-smallest worker drain, or zero for one worker; not GPU idle time"
    ),
}


def _nonnegative(value, name):
    if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
        raise ValueError(f"Expected a finite nonnegative measurement: {name}")

    return value


def _counter(value, name):
    if type(value) is not int or value < 0:
        raise ValueError(f"Expected a nonnegative integer counter: {name}")

    return value


def _ratio(numerator, denominator, *, scale=1):
    return scale * numerator / denominator if denominator else None


def _memory_peak(workers, key):
    observed = [worker[key] for worker in workers if worker[key] is not None]
    for value in observed:
        _counter(value, key)

    return max(observed, default=None)


def work_aware_metrics(metrics: dict, requested_width: int) -> dict:
    """Derive reporting context from validated accepted-run metrics.

    Missing required evidence fails explicitly. Zero generation or slot
    denominators return None. Recorded absent memory peaks remain None;
    sampled device memory and PyTorch peaks are separate measurements.
    """
    if type(requested_width) is not int or requested_width < 1:
        raise ValueError("Requested chunk width must be a positive integer")

    seconds = _nonnegative(metrics["complete_job_seconds"], "complete_job_seconds")
    allocated_gpus = _counter(metrics["allocated_gpus"], "allocated_gpus")
    if seconds == 0 or allocated_gpus == 0:
        raise ValueError("Complete-job seconds and allocated GPUs must be positive")

    work = metrics["work"]
    chunk_calls = _counter(work["chunk_calls"], "chunk_calls")
    merge_calls = _counter(work.get("merge_calls", 0), "merge_calls")
    generated_tokens = _counter(work["generated_tokens"], "generated_tokens")
    chunk = metrics["work_by_stage"]["chunk"]
    chunk_generated = _counter(chunk["generated_tokens"], "chunk.generated_tokens")
    chunk_input = _counter(chunk["input_tokens"], "chunk.input_tokens")
    padding = _counter(chunk["padding_tokens"], "chunk.padding_tokens")
    inactive = _counter(chunk["eos_inactive_slots"], "chunk.eos_inactive_slots")
    chunk_seconds = _nonnegative(
        chunk["gpu_execution_seconds"], "chunk.gpu_execution_seconds"
    )
    merge = metrics["work_by_stage"].get("merge")
    if merge is None and merge_calls:
        raise ValueError("Recorded merge calls require merge-stage work evidence")

    merge_generated = (
        _counter(merge["generated_tokens"], "merge.generated_tokens")
        if merge is not None
        else 0
    )
    batches = chunk_batch_evidence(metrics, requested_width)
    physical_batches = sum(batches["chunk_batch_histogram"].values())

    workers = list(metrics["workers"].values())
    if not workers:
        raise ValueError("Work-aware reporting requires worker measurements")

    drains = sorted(
        _nonnegative(worker["end_of_job_drain_seconds"], "end_of_job_drain_seconds")
        for worker in workers
    )

    return {
        "generated_tokens_per_second": generated_tokens / seconds,
        "generated_tokens_per_allocated_gpu_second": generated_tokens
        / (allocated_gpus * seconds),
        "physical_chunk_batches": physical_batches,
        "achieved_max_chunk_width": batches["achieved_max_chunk_width"],
        "mean_chunk_batch_width": chunk_calls / physical_batches,
        "full_chunk_batch_percent": 100
        * batches["full_chunk_batches"]
        / physical_batches,
        "partial_chunk_batches": batches["partial_chunk_batches"],
        "chunk_batch_histogram": batches["chunk_batch_histogram"],
        "padding_input_slot_percent": _ratio(padding, chunk_input + padding, scale=100),
        "inactive_generation_slot_percent": _ratio(
            inactive, chunk_generated + inactive, scale=100
        ),
        "summed_chunk_generation_seconds": chunk_seconds,
        "chunk_requests_per_generation_second": _ratio(chunk_calls, chunk_seconds),
        "chunk_generated_tokens_per_generation_second": _ratio(
            chunk_generated, chunk_seconds
        ),
        "chunk_generated_tokens": chunk_generated,
        "merge_generated_tokens": merge_generated,
        "peak_sampled_device_memory_bytes": _memory_peak(
            workers, "sampled_device_memory_peak_bytes"
        ),
        "pytorch_peak_allocated_bytes": _memory_peak(
            workers, "pytorch_peak_allocated_bytes"
        ),
        "pytorch_peak_reserved_bytes": _memory_peak(
            workers, "pytorch_peak_reserved_bytes"
        ),
        "average_worker_drain_seconds": statistics.mean(drains),
        "final_worker_only_seconds": drains[1] if len(drains) > 1 else 0,
    }
