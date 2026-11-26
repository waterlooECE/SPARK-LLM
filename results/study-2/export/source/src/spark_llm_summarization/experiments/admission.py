"""CPU-only admission screen, with the production batcher as the window oracle."""

from collections import Counter, deque
from dataclasses import asdict
import json
from pathlib import Path

from spark_llm_summarization.artifacts import file_sha256, read_json
from spark_llm_summarization.experiments.runner import load_campaign
from spark_llm_summarization.models import (
    ChunkSummary,
    MergePlan,
    SummaryPayload,
    TokenizedDocument,
)
from spark_llm_summarization.summarization.batching import summarize_partition
from spark_llm_summarization.summarization.merge import build_merge_plan
from spark_llm_summarization.summarization.streaming import summarize_streaming_partition


class _OrderRecorder:
    """Record actual batch membership and check ordered merge inputs without a model."""

    def __init__(self, plans):
        self.merge_fan_in = max((plan.fan_in for plan in plans), default=2)
        self.max_new_tokens = plans[0].max_summary_tokens if plans else 256
        self.calls = []
        self.merges = deque(
            (plan.document_id, node) for plan in plans for node in plan.nodes
        )

    def summarize_chunks(self, chunks):
        identifiers = [
            f"{chunk.document_id}/chunk:{chunk.chunk_id}" for chunk in chunks
        ]
        self.calls.append(dict(stage="chunk", nodes=identifiers))

        return tuple(
            ChunkSummary(chunk.document_id, chunk.chunk_id, identifier, (1,))
            for chunk, identifier in zip(chunks, identifiers)
        )

    def summarize_merge(self, payloads):
        document_id, node = self.merges.popleft()
        expected = [f"{document_id}/{key}" for key in node.predecessor_ids]
        if [payload.summary for payload in payloads] != expected:
            raise ValueError("The production replay changed merge child order")

        identifier = f"{document_id}/{node.node_id}"
        self.calls.append(dict(stage="merge", nodes=[identifier]))
        return SummaryPayload(identifier, (1,))


def fifo_schedule(plans, *, width, admission, rolling):
    """Replay arrival FIFO with serial calls and refill only after batch completion.

    Newly ready merges enter behind queued work. Chunk batches consume only
    consecutive chunk requests at the queue head. Simultaneous readiness uses
    document order and canonical node order. No duration or memory is predicted.
    """
    if any(type(bound) is not int or bound < 1 for bound in (width, admission)):
        raise ValueError("Positive batch and admission bounds required")

    if len({plan.document_id for plan in plans}) != len(plans):
        raise ValueError("Document IDs must be unique")

    for plan in plans:
        canonical = build_merge_plan(
            plan.document_id,
            plan.chunk_count,
            fan_in=plan.fan_in,
            max_summary_tokens=plan.max_summary_tokens,
        )
        if plan != canonical:
            raise ValueError("Use unchanged canonical merge graphs")

    active, completed_nodes = {}, {}
    pending, queued = deque(), set()
    calls, admissions, completions = [], [], []
    next_document = 0
    peak_active = 0

    def admit():
        nonlocal next_document, peak_active
        while len(active) < admission and next_document < len(plans):
            plan = plans[next_document]
            next_document += 1
            active[plan.document_id] = plan
            completed_nodes[plan.document_id] = set()
            admissions.append(dict(document_id=plan.document_id, after_call=len(calls)))
            for index in range(plan.chunk_count):
                key = (plan.document_id, f"chunk:{index}")
                pending.append(key)
                queued.add(key)
        peak_active = max(peak_active, len(active))

    admit()
    while active:
        if not pending:
            raise ValueError("An incomplete graph has no ready request")

        batch = [pending.popleft()]
        stage = "chunk" if batch[0][1].startswith("chunk:") else "merge"
        if stage == "chunk":
            while pending and len(batch) < width and pending[0][1].startswith("chunk:"):
                batch.append(pending.popleft())

        calls.append(dict(stage=stage, nodes=[f"{doc}/{node}" for doc, node in batch]))
        for document_id, node_id in batch:
            completed_nodes[document_id].add(node_id)

        for document_id, plan in active.items():
            done = completed_nodes[document_id]
            for node in plan.nodes:
                key = (document_id, node.node_id)
                if key not in queued and set(node.predecessor_ids) <= done:
                    pending.append(key)
                    queued.add(key)

        finished = [
            identifier
            for identifier, plan in active.items()
            if plan.final_node_id in completed_nodes[identifier]
        ]
        for identifier in finished:
            del active[identifier]
            completions.append(dict(document_id=identifier, after_call=len(calls)))

        if rolling or not active:
            admit()

    expected = Counter()
    for plan in plans:
        for index in range(plan.chunk_count):
            expected[f"{plan.document_id}/chunk:{index}"] += 1
        for node in plan.nodes:
            expected[f"{plan.document_id}/{node.node_id}"] += 1
    if Counter(node for call in calls for node in call["nodes"]) != expected:
        raise ValueError("The replay changed logical call coverage")

    return dict(
        calls=calls,
        admissions=admissions,
        completions=completions,
        peak_admitted_documents=peak_active,
        chunk_batches=sum(call["stage"] == "chunk" for call in calls),
    )


def production_schedule(
    plans: list[MergePlan], *, width: int, admission: int | None
) -> list[dict]:
    """Replay a report stream or fixed windows with ordered merge checks.

    Only graph structure affects dispatch. This does not run inference or predict
    padding, durations, memory use or summary quality.
    """
    if len({plan.max_summary_tokens for plan in plans}) > 1:
        raise ValueError("Use one common output budget")

    if len({plan.document_id for plan in plans}) != len(plans):
        raise ValueError("Document IDs must be unique")

    recorder = _OrderRecorder(plans)
    documents = [
        TokenizedDocument(plan.document_id, (1,) * plan.chunk_count) for plan in plans
    ]
    controls = dict(
        plans={plan.document_id: plan for plan in plans}, width=width, max_source_tokens=1
    )
    if admission is None:
        summarize_streaming_partition(documents, recorder, **controls)
    else:
        summarize_partition(documents, recorder, admission=admission, **controls)

    expected = Counter()
    for plan in plans:
        expected.update(
            f"{plan.document_id}/chunk:{index}" for index in range(plan.chunk_count)
        )
        expected.update(f"{plan.document_id}/{node.node_id}" for node in plan.nodes)

    observed = Counter(node for call in recorder.calls for node in call["nodes"])
    if observed != expected or recorder.merges:
        raise ValueError("The production replay changed logical call coverage")

    return recorder.calls


def compare_admission(plans, *, width=4, admission=2):
    """Compare refill rules only when the FIFO window matches production ordering."""
    window = fifo_schedule(plans, width=width, admission=admission, rolling=False)
    rolling = fifo_schedule(plans, width=width, admission=admission, rolling=True)
    production_calls = production_schedule(plans, width=width, admission=admission)
    matches = window["calls"] == production_calls

    return dict(
        width=width,
        admission=admission,
        chunk_counts=[plan.chunk_count for plan in plans],
        baseline_matches_production=matches,
        dispatch_changes=(window["calls"] != rolling["calls"]) if matches else None,
        chunk_batches_saved=(window["chunk_batches"] - rolling["chunk_batches"])
        if matches
        else None,
        window=window,
        rolling=rolling,
        production_calls=production_calls,
    )


def fixture_screen():
    """Check mixed lengths, pass-through completion, supply limits and recursion."""
    fixtures = (
        ("multi-chunk", (2, 9, 3, 8), 128),
        ("early-single-chunk", (1, 9, 1, 8), 128),
        ("late-single-chunk", (9, 1, 8, 1), 128),
        ("all-single-chunk", (1, 1, 1, 1, 1), 128),
        ("recursive-merges", (5, 6, 3, 2), 2),
    )
    cases = []
    for name, counts, fan_in in fixtures:
        plans = [
            build_merge_plan(f"doc-{index}", count, fan_in=fan_in)
            for index, count in enumerate(counts)
        ]
        for width in (1, 4):
            cases.append(dict(name=name, **compare_admission(plans, width=width)))

    return cases


def campaign_screen(campaign):
    """Replay source graphs from the first accepted run per document-owned condition.

    Input must be a completed, verified local copy. Only graph shape, document
    order and batch controls are used. Generated text and measured time are not
    inputs to this mechanism screen.
    """
    campaign = Path(campaign).resolve()
    for directory in (campaign, campaign.parent):
        status = directory / "status.json"
        if status.exists() and read_json(status).get("state") == "running":
            raise ValueError("Use a stopped local campaign copy")

    plan = load_campaign(campaign)
    summary = read_json(campaign / "reports/summary.json")
    if not summary["complete"] or summary["campaign_id"] != plan["campaign_id"]:
        raise ValueError("Use a completed, verified campaign copy")

    conditions = {condition["id"]: condition for condition in plan["conditions"]}
    selected, cases = set(), []
    inputs = {
        name: file_sha256(campaign / name)
        for name in ("plan.json", "reports/summary.json")
    }
    for run in sorted(summary["runs"], key=lambda run: run["order_index"]):
        if run["condition_id"] in selected or run["state"] != "success":
            continue

        selected.add(run["condition_id"])
        config_path = conditions[run["condition_id"]]["config"]
        config = read_json(campaign / config_path)
        if (
            config["execution"].get("scheduling_mode", "document_owned")
            != "document_owned"
            or "max_inflight_documents" not in config["batching"]
        ):
            continue

        result = campaign / run["result"]
        if not result.resolve().is_relative_to(campaign):
            raise ValueError("Run results must remain inside the campaign copy")

        saved_plans = read_json(result / "plans.json")
        for name in ("plans.json", "partition-results.json"):
            relative = (result / name).relative_to(campaign).as_posix()
            inputs[relative] = file_sha256(campaign / relative)
        inputs[config_path] = file_sha256(campaign / config_path)

        for partition in read_json(result / "partition-results.json"):
            plans = []
            for identifier in partition["document_ids"]:
                saved = saved_plans[identifier]
                graph = build_merge_plan(
                    identifier,
                    saved["chunk_count"],
                    fan_in=saved["fan_in"],
                    max_summary_tokens=saved["max_summary_tokens"],
                )
                if json.loads(json.dumps(asdict(graph))) != saved:
                    raise ValueError("Saved graph differs from its canonical topology")
                plans.append(graph)

            cases.append(
                dict(
                    run_id=run["run_id"],
                    condition_id=run["condition_id"],
                    partition_id=partition["partition_id"],
                    **compare_admission(
                        plans,
                        width=config["batching"]["chunk_width"],
                        admission=config["batching"]["max_inflight_documents"],
                    ),
                )
            )

    return dict(campaign_id=plan["campaign_id"], input_files=inputs, cases=cases)
