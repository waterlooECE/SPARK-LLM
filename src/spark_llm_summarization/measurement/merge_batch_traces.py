"""Trace physical merge batches with per-report dependency events."""

from collections import defaultdict
import uuid

from spark_llm_summarization.measurement.traces import validate_call_traces


def traced_merge_requests(requests, summarizer, generate):
    """Trace a merge batch as ordered calls with independent dependencies."""
    batch_id = uuid.uuid4().hex
    records = []

    for trace, node_id, predecessors in requests:
        document_id = trace.plan.document_id
        ready = max((trace.outputs[key] for key in predecessors), default=trace.ready)
        common = dict(
            document_id=document_id,
            node_id=node_id,
            call_id=f"{document_id}/{node_id}",
            batch_id=batch_id,
            predecessor_ids=[f"{document_id}/{key}" for key in predecessors],
        )
        queued = trace.trace.emit("call_queued", dependency_ready_ns=ready, **common)
        dispatched = trace.trace.emit("call_dispatched", **common)
        records.append(
            dict(
                trace=trace,
                common=common,
                ready=ready,
                queued=queued,
                dispatched=dispatched,
                observed={},
            )
        )

    previous = summarizer.on_event

    def observe(event, fields):
        fields = dict(fields)

        if "row_index" not in fields:
            records[0]["trace"].trace.emit(event, **fields)

            return

        index = fields.pop("row_index")
        row = records[index]
        row["observed"][event] = row["trace"].trace.emit(
            event, **row["common"], **fields
        )
        row["observed"].update(fields)

    summarizer.on_event = observe

    try:
        outputs = generate()
        if len(outputs) != len(records):
            raise ValueError("Tensor batch returned a different number of requests")

        for row in records:
            observed, trace = row["observed"], row["trace"]
            trace.trace.emit(
                "call_completed",
                **row["common"],
                dependency_ready_ns=row["ready"],
                queue_entry_ns=row["queued"],
                dispatch_ns=row["dispatched"],
                gpu_start_ns=observed["gpu_execution_started"],
                gpu_end_ns=observed["gpu_execution_finished"],
                output_available_ns=observed["output_available"],
                statistics={
                    k: v
                    for k, v in observed.items()
                    if k
                    not in {
                        "request_prepared",
                        "gpu_execution_started",
                        "gpu_execution_finished",
                        "output_available",
                    }
                },
            )
            trace.outputs[row["common"]["node_id"]] = observed["output_available"]

        return outputs
    except BaseException as exc:
        for row in records:
            row["trace"].trace.emit(
                "call_failed",
                **row["common"],
                error_type=type(exc).__name__,
                error=str(exc),
            )

        raise
    finally:
        summarizer.on_event = previous


def validate_run_call_traces(
    events,
    plans,
    *,
    source_token_counts,
    chunk_source_tokens,
    merge_width,
    distributed=False,
):
    """Validate physical merge membership and reuse the existing graph checks."""
    if merge_width == 1:
        return validate_call_traces(
            events,
            plans,
            source_token_counts=source_token_counts,
            chunk_source_tokens=chunk_source_tokens,
            distributed=distributed,
        )

    merge_events = defaultdict(list)
    for event in events:
        if event["scope"] == "document" and event.get("predecessor_ids"):
            merge_events[event["call_id"]].append(event)

    completed = {}
    batches = defaultdict(list)
    chunk_batch_ids = {
        event["batch_id"]
        for event in events
        if event["event"] == "call_completed" and not event["predecessor_ids"]
    }
    for identifier, records in merge_events.items():
        finishes = [row for row in records if row["event"] == "call_completed"]
        if len(finishes) != 1:
            raise ValueError("Missing or duplicate merge completion")

        (call,) = finishes
        batch_id = call["batch_id"]
        if batch_id in chunk_batch_ids or any(
            row["batch_id"] != batch_id for row in records
        ):
            raise ValueError("Merge batch membership differs across raw events")

        completed[identifier] = call
        batches[batch_id].append(call)

    scalar_fields = dict(batch_width=1, padding_tokens=0, eos_inactive_slots=0)
    for batch in batches.values():
        if len(batch) > merge_width:
            raise ValueError("Merge batch exceeds its configured width")

        if len({row["document_id"] for row in batch}) != len(batch):
            raise ValueError("A merge batch has more than one request for a report")

        max_input = max(row["statistics"]["input_tokens"] for row in batch)
        max_output = max(row["statistics"]["generated_tokens"] for row in batch)
        for call in batch:
            stats = call["statistics"]
            expected = dict(
                batch_width=len(batch),
                padding_tokens=max_input - stats["input_tokens"],
                eos_inactive_slots=max_output - stats["generated_tokens"],
            )
            raw = merge_events[call["call_id"]]
            if (
                any(type(stats[key]) is not int or stats[key] != value
                    for key, value in expected.items())
                or any(call[key] != batch[0][key] for key in ("host", "pid", "task"))
                or any(
                    row[key] != expected[key]
                    for row in raw
                    for key in expected.keys() & row.keys()
                )
            ):
                raise ValueError("Merge batch task, padding or EOS accounting differs")

    # The shared graph validator historically treats every merge as a scalar call.
    # Project the verified batch fields for that check, then return the raw counters.
    graph_events = []
    for event in events:
        identifier = event.get("call_id")
        if identifier not in completed:
            graph_events.append(event)
            continue

        row = dict(event, batch_id=identifier)
        row.update({key: scalar_fields[key] for key in scalar_fields.keys() & row.keys()})
        if "statistics" in row:
            row["statistics"] = dict(row["statistics"], **scalar_fields)

        graph_events.append(row)

    calls = validate_call_traces(
        graph_events,
        plans,
        source_token_counts=source_token_counts,
        chunk_source_tokens=chunk_source_tokens,
        distributed=distributed,
    )
    calls.update(completed)
    return calls

