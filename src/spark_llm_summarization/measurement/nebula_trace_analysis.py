"""Describe saved report latency and tensor batching without new inference."""

from collections import Counter, defaultdict
import csv
import json
import math
from pathlib import Path
from statistics import mean, median
import tarfile

from ..artifacts import file_sha256
from ..experiments.bundles import verify_bundle
from .metrics import interval_union_ns
from .nebula_comparison import frozen_cohort, match_cohorts
from .traces import validate_call_traces

FOCUS_SHAPES = ("s2048-b1", "s2048-b15", "s30720-b1")
TOKEN_FIELDS = (
    "input_tokens",
    "payload_input_tokens",
    "prompt_tokens",
    "generated_tokens",
    "payload_tokens",
    "padding_tokens",
    "eos_inactive_slots",
)


def length_groups(documents: list[dict], groups: int) -> dict[str, int]:
    """Assign source-only rank groups, with ID tie breaks and floor boundaries."""
    ordered = sorted(
        documents, key=lambda row: (row["source_token_count"], row["document_id"])
    )
    if groups < 1 or len(ordered) < groups:
        raise ValueError("Length groups require at least one report per group")

    result = {}
    for group in range(groups):
        start = len(ordered) * group // groups
        finish = len(ordered) * (group + 1) // groups
        for document in ordered[start:finish]:
            result[document["document_id"]] = group + 1

    if len(result) != len(documents):
        raise ValueError("Duplicate document ID in length grouping")

    return result


def _percent(numerator: float, denominator: float) -> float:
    return 100 * numerator / denominator if denominator else 0.0


def _distribution(values: list[float]) -> dict:
    """Use nearest-rank quartiles, retaining the finite cohort as the denominator."""
    ordered = sorted(values)
    if not ordered or any(not math.isfinite(value) for value in ordered):
        raise ValueError("A descriptive distribution needs finite observations")

    return dict(
        median=median(ordered),
        p25=ordered[math.ceil(0.25 * len(ordered)) - 1],
        p75=ordered[math.ceil(0.75 * len(ordered)) - 1],
        minimum=ordered[0],
        maximum=ordered[-1],
    )


def summarize_trace(
    events: list[dict], plans: dict, documents: list[dict], config: dict
) -> tuple[list[dict], dict]:
    """Validate logical events and count shared GPU batches once.

    Report latency uses a single worker's monotonic clock. A report's touched
    GPU intervals can overlap another report's; neither sum is job wall time.
    """
    counts = {row["document_id"]: row["source_token_count"] for row in documents}
    if set(plans) != set(counts):
        raise ValueError("Plans do not cover the frozen reports")

    calls = validate_call_traces(
        events,
        plans,
        source_token_counts=counts,
        chunk_source_tokens=config["chunking"]["max_source_tokens"],
    )
    starts = {
        row["document_id"]: row for row in events if row["event"] == "document_started"
    }
    finishes = {
        row["document_id"]: row
        for row in events
        if row["event"] == "document_completed"
    }
    by_document, batches = defaultdict(list), defaultdict(list)
    for call in calls.values():
        by_document[call["document_id"]].append(call)
        batches[call["batch_id"]].append(call)

    batch_rows = []
    for members in batches.values():
        first = members[0]
        stats = first["statistics"]
        if any(
            row["statistics"]["stage"] != stats["stage"]
            or row["statistics"]["generation_seconds"] != stats["generation_seconds"]
            for row in members
        ):
            raise ValueError("Shared tensor batch has inconsistent stage or timer")

        if stats["batch_width"] > config["batching"][f"{stats['stage']}_width"]:
            raise ValueError("Observed batch exceeds the configured width")

        batch_rows.append(
            dict(
                stage=stats["stage"],
                width=len(members),
                seconds=stats["generation_seconds"],
            )
        )

    reports = []
    for identifier in counts:
        start, finish = starts[identifier], finishes[identifier]
        if any(start[key] != finish[key] for key in ("host", "pid", "task")):
            raise ValueError("Report latency crosses worker clocks or tasks")

        elapsed = (finish["monotonic_ns"] - start["monotonic_ns"]) / 1e9
        if elapsed <= 0:
            raise ValueError("Nonpositive report latency")

        selected = by_document[identifier]
        chunk = [row for row in selected if row["statistics"]["stage"] == "chunk"]
        final = calls[finish["final_call_id"]]["statistics"]
        row = dict(
            document_id=identifier,
            source_tokens=counts[identifier],
            report_elapsed_seconds=elapsed,
            chunk_calls=len(chunk),
            merge_calls=len(selected) - len(chunk),
            final_generated_tokens=final["generated_tokens"],
            final_cap_hit_fraction=float(final["hit_token_cap"]),
            final_eos_fraction=float(final["eos_reached"]),
            chunk_width_exposure=mean(
                call["statistics"]["batch_width"] for call in chunk
            ),
            touched_gpu_interval_seconds=interval_union_ns(
                (call["gpu_start_ns"], call["gpu_end_ns"]) for call in selected
            )
            / 1e9,
        )
        for key in TOKEN_FIELDS:
            row[key] = sum(call["statistics"][key] for call in selected)

        row["chunk_generated_tokens"] = sum(
            call["statistics"]["generated_tokens"] for call in chunk
        )
        row["chunk_eos_inactive_slots"] = sum(
            call["statistics"]["eos_inactive_slots"] for call in chunk
        )
        reports.append(row)

    chunks = [row for row in batch_rows if row["stage"] == "chunk"]
    merges = [row for row in batch_rows if row["stage"] == "merge"]
    chunk_seconds = sum(row["seconds"] for row in chunks)
    merge_seconds = sum(row["seconds"] for row in merges)
    chunk_input = sum(
        call["statistics"]["input_tokens"]
        for call in calls.values()
        if call["statistics"]["stage"] == "chunk"
    )
    padding = sum(row["padding_tokens"] for row in reports)
    generated = sum(row["chunk_generated_tokens"] for row in reports)
    inactive = sum(row["chunk_eos_inactive_slots"] for row in reports)
    run = dict(
        chunk_batches=len(chunks),
        merge_batches=len(merges),
        mean_chunk_batch_width=mean(row["width"] for row in chunks),
        full_chunk_batch_percent=_percent(
            sum(row["width"] == config["batching"]["chunk_width"] for row in chunks),
            len(chunks),
        ),
        chunk_generate_seconds=chunk_seconds,
        merge_generate_seconds=merge_seconds,
        scalar_merge_generate_percent=_percent(
            merge_seconds, chunk_seconds + merge_seconds
        ),
        padding_input_slot_percent=_percent(padding, chunk_input + padding),
        chunk_inactive_generation_slot_percent=_percent(inactive, generated + inactive),
        chunk_batch_width_counts=dict(Counter(row["width"] for row in chunks)),
    )
    return reports, run


def reconcile_work(reports: list[dict], run: dict, metrics: dict) -> None:
    """Reject partial traces or double-counting against accepted run counters."""
    for key in (*TOKEN_FIELDS, "chunk_calls", "merge_calls"):
        if sum(row[key] for row in reports) != metrics["work"][key]:
            raise ValueError(f"Trace work differs from accepted metrics: {key}")

    if len(reports) != metrics["document_count"]:
        raise ValueError("Trace report count differs from accepted metrics")

    for stage in ("chunk", "merge"):
        expected = (
            metrics["work_by_stage"].get(stage, {}).get("generate_timer_seconds", 0)
        )
        if not math.isclose(run[f"{stage}_generate_seconds"], expected, abs_tol=1e-7):
            raise ValueError(f"Unique {stage} batch time differs from accepted metrics")


def report_medians(rows: list[dict]) -> list[dict]:
    """Pair report latency within repetition, then collapse timing repetitions."""
    baselines = {
        (row["model"], row["repetition"], row["document_id"]): row[
            "report_elapsed_seconds"
        ]
        for row in rows
        if row["condition_id"] == "s2048-b1"
    }
    grouped = defaultdict(list)
    for row in rows:
        baseline = baselines[row["model"], row["repetition"], row["document_id"]]
        grouped[row["model"], row["condition_id"], row["document_id"]].append(
            dict(
                row,
                paired_report_latency_ratio=baseline / row["report_elapsed_seconds"],
            )
        )

    result = []
    metadata = (
        "model",
        "condition_id",
        "document_id",
        "source_tokens",
        "length_stratum",
        "length_bin",
    )
    metadata_keys = set(metadata)
    for selected in grouped.values():
        if sorted(row["repetition"] for row in selected) != [1, 2, 3]:
            raise ValueError(
                "Need three timing observations for every report and condition"
            )

        first = selected[0]
        row = {key: first[key] for key in metadata}
        for key, value in first.items():
            if key not in metadata_keys | {"run_id", "repetition"} and isinstance(
                value, (int, float)
            ):
                values = [other[key] for other in selected]
                row[key] = mean(values) if key.endswith("_fraction") else median(values)
        row["timing_repetitions"] = 3
        result.append(row)

    return result


def grouped_reports(rows: list[dict], field: str) -> list[dict]:
    """Describe report medians within source-only groups, without pooled-repeat CIs."""
    grouped = defaultdict(list)
    for row in rows:
        grouped[row["model"], row["condition_id"], row[field]].append(row)

    result = []
    quantities = (
        "source_tokens",
        "report_elapsed_seconds",
        "generated_tokens",
        "chunk_calls",
        "merge_calls",
        "final_generated_tokens",
        "chunk_width_exposure",
        "paired_report_latency_ratio",
    )
    for (model, condition, group), selected in grouped.items():
        row = dict(
            model=model, condition_id=condition, **{field: group}, reports=len(selected)
        )
        for key in quantities:
            row.update(
                {
                    f"{key}_{name}": value
                    for name, value in _distribution(
                        [item[key] for item in selected]
                    ).items()
                }
            )
        generated = sum(item["chunk_generated_tokens"] for item in selected)
        inactive = sum(item["chunk_eos_inactive_slots"] for item in selected)
        row["chunk_inactive_generation_slot_percent"] = _percent(
            inactive, generated + inactive
        )
        row["final_cap_hit_percent"] = 100 * mean(
            item["final_cap_hit_fraction"] for item in selected
        )
        result.append(row)

    return result


def _write_csv(path: Path, rows: list[dict]) -> None:
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def _read_json(path: Path) -> dict:
    return json.loads(path.read_text())


def _fourteen_trace_hashes(snapshot: Path, comparison: dict) -> dict[str, str]:
    """Recover every accepted trace digest from the verified transfer archives."""
    campaign = snapshot / "verified-study/input-shape"
    current = snapshot
    expected = comparison["transfer"]
    hashes = {}
    runs = set()
    while "added_run" in expected:
        run = expected["added_run"]
        checkpoint = current / f"run{len(expected['accepted_run_ids'])}-checkpoint"
        (name,) = (
            key
            for key in expected["checkpoint_archive_sha256"]
            if key.endswith("-attempt.tar.gz")
        )
        archive = checkpoint / name
        if file_sha256(archive) != expected["checkpoint_archive_sha256"][name]:
            raise ValueError(f"Transferred attempt archive changed: {run}")

        members = verify_bundle(archive)["files"]
        hashes.update(
            {
                str(campaign / "attempts" / run / "attempt-0001" / member): entry[
                    "sha256"
                ]
                for member, entry in members.items()
            }
        )
        runs.add(run)
        current = snapshot.parent / Path(expected["previous_snapshot"]).name
        verification = current / "transfer-verification.json"
        if (
            file_sha256(verification)
            != expected["previous_transfer_verification_sha256"]
        ):
            raise ValueError("The previous 14B transfer receipt changed")

        expected = _read_json(verification)

    archive = current / "accepted-evidence.tar.gz"
    if file_sha256(archive) != expected["archive_sha256"]:
        raise ValueError("The base 14B transfer archive changed")

    with tarfile.open(archive, "r|gz") as stream:
        member = stream.next()
        if (
            member is None
            or member.name != "transfer-manifest.json"
            or not member.isfile()
        ):
            raise ValueError("The verified 14B transfer lacks its file inventory")

        inventory = json.load(stream.extractfile(member))

    if (
        inventory["frozen_plan_sha256"] != comparison["transfer"]["frozen_plan_sha256"]
        or inventory["accepted_run_ids"] != expected["accepted_run_ids"]
        or set(inventory["accepted_run_ids"]) | runs
        != set(comparison["transfer"]["accepted_run_ids"])
    ):
        raise ValueError(
            "14B transfer inventories differ from the completed comparison"
        )

    prefix = "runs/input-shape/attempts/"
    hashes.update(
        {
            str(campaign / "attempts" / name.removeprefix(prefix)): entry["sha256"]
            for name, entry in inventory["files"].items()
            if name.startswith(prefix)
        }
    )
    return hashes


def analyze_saved_traces(
    root: Path,
    comparison_path: Path,
    protocol_path: Path,
    studies: dict[str, Path],
    output: Path,
    *,
    fourteen_snapshot: Path | None = None,
) -> dict:
    """Analyze the accepted matched cohorts into a new local directory."""
    root, output = root.resolve(), output.resolve()
    if output.exists() or not output.is_relative_to(root / "results"):
        raise ValueError("Use a new local results directory")

    if any(
        output.is_relative_to(path.resolve())
        for path in (*studies.values(), comparison_path.parent)
    ):
        raise ValueError("Analysis output must be outside retained evidence")

    comparison = json.loads(comparison_path.read_text())
    protocol = json.loads(protocol_path.read_text())
    if (
        comparison["state"] != "comparison_ready"
        or comparison["accepted_timings"] != 66
        or comparison["measured_models"] != ["1.5B", "7B"]
    ):
        raise ValueError("Need the completed matched two-model comparison")

    sources = {
        str(path.resolve()): file_sha256(path)
        for path in (comparison_path, protocol_path)
    }
    cohorts = {
        label: frozen_cohort(path, protocol["models"][label], protocol, sources)
        for label, path in studies.items()
    }
    match_cohorts(cohorts["1.5B"], cohorts["7B"])
    accepted_runs = comparison["runs"]
    quality_verdicts = comparison["quality_verdicts"]
    input_hashes = dict(comparison["input_sha256"])
    if fourteen_snapshot is not None:
        snapshot = fourteen_snapshot.resolve()
        study = snapshot / "verified-study"
        if output.is_relative_to(snapshot):
            raise ValueError("Analysis output must be outside retained evidence")

        matched_path = snapshot / "comparison/comparison.json"
        matched = _read_json(matched_path)
        plan = _read_json(study / "input-shape/plan.json")
        config_path = study / "input-shape" / plan["conditions"][0]["config"]
        model = _read_json(config_path)["model"]
        cohorts["14B"] = frozen_cohort(
            study,
            {
                "campaign_id": matched["campaign_id"],
                "plan_sha256": matched["transfer"]["frozen_plan_sha256"],
                "name": model["name"],
                "revision": model["revision"],
            },
            protocol,
            sources,
        )
        match_cohorts(cohorts["1.5B"], cohorts["14B"])

        sources[str(matched_path)] = file_sha256(matched_path)
        input_hashes.update(_fourteen_trace_hashes(snapshot, matched))
        accepted_runs = [
            *accepted_runs,
            *(row for row in matched["runs"] if row["model"] == "14B"),
        ]
        quality_verdicts = {
            **quality_verdicts,
            "14B": matched["quality"]["full_preservation_verdict"],
        }

    def bound(path: Path) -> dict | None:
        name = str(path.resolve())
        expected = input_hashes.get(name)
        if expected is None or file_sha256(path) != expected:
            raise ValueError(f"Missing or changed comparison-bound input: {path}")

        sources[name] = expected
        return json.loads(path.read_text()) if path.suffix == ".json" else None

    reports, runs, widths = [], [], []
    for model, cohort in cohorts.items():
        observed = [row for row in accepted_runs if row["model"] == model]
        if len(observed) != 33 or {row["run_id"] for row in observed} != set(
            cohort["runs"]
        ):
            raise ValueError("Comparison does not cover all frozen runs")

        documents = next(iter(cohort["conditions"].values()))["documents"]
        strata, bins = length_groups(documents, 3), length_groups(documents, 10)
        for saved in observed:
            planned = cohort["runs"][saved["run_id"]]
            condition = cohort["conditions"][planned["condition_id"]]
            if condition["documents"] != documents:
                raise ValueError("Conditions do not share the same ordered reports")

            result = (
                cohort["campaign"]
                / "attempts"
                / saved["run_id"]
                / saved["attempt"]
                / "result"
            )
            accepted, metrics = (
                bound(result / "accepted.json"),
                bound(result / "metrics.json"),
            )
            config, plans = (
                bound(result / "resolved-config.json"),
                bound(result / "plans.json"),
            )
            manifest, session = (
                bound(result / "input-manifest.json"),
                bound(result / "raw/session.json"),
            )
            if (
                not accepted["success"]
                or accepted["mode"] != "benchmark"
                or config != condition["config"]
                or manifest["documents"] != documents
                or metrics["complete_job_seconds"] != saved["complete_job_seconds"]
            ):
                raise ValueError("Accepted attempt differs from the frozen benchmark")

            events = []
            for path in sorted((result / "raw/traces").glob("*.jsonl")):
                bound(path)
                with path.open() as stream:
                    for line in stream:
                        event = json.loads(line)
                        if event["run_id"] != session["run_id"]:
                            raise ValueError("Foreign run in saved trace")
                        if event["scope"] == "document":
                            events.append(event)

            document_rows, batch_row = summarize_trace(events, plans, documents, config)
            reconcile_work(document_rows, batch_row, metrics)
            metadata = dict(
                model=model,
                run_id=saved["run_id"],
                condition_id=planned["condition_id"],
                repetition=planned["repetition"],
            )
            for row in document_rows:
                identifier = row["document_id"]
                reports.append(
                    dict(
                        **metadata,
                        length_stratum=strata[identifier],
                        length_bin=bins[identifier],
                        **row,
                    )
                )

            histogram = batch_row.pop("chunk_batch_width_counts")
            widths.extend(
                dict(**metadata, observed_chunk_width=width, tensor_batches=count)
                for width, count in sorted(histogram.items())
            )
            runs.append(
                dict(
                    **metadata,
                    requested_width=config["batching"]["chunk_width"],
                    chunk_source_tokens=config["chunking"]["max_source_tokens"],
                    complete_job_seconds=saved["complete_job_seconds"],
                    **batch_row,
                )
            )
            print(f"Verified local traces: {model} {saved['run_id']}", flush=True)

    if any(file_sha256(Path(name)) != digest for name, digest in sources.items()):
        raise ValueError("Retained input changed during trace analysis")

    medians = report_medians(reports)
    report = dict(
        state="complete",
        accepted_runs=len(runs),
        report_timing_observations=len(reports),
        distinct_report_condition_observations=len(medians),
        unique_reports=500,
        quality_verdicts=quality_verdicts,
        campaign_ids={
            label: cohort["model"]["campaign_id"] for label, cohort in cohorts.items()
        },
        runs=runs,
        batch_widths=widths,
        strata=grouped_reports(medians, "length_stratum"),
        bins=grouped_reports(medians, "length_bin"),
        source_sha256=sources,
        implementation_sha256={
            str(Path(__file__).resolve()): file_sha256(Path(__file__)),
            str(Path(validate_call_traces.__code__.co_filename).resolve()): file_sha256(
                Path(validate_call_traces.__code__.co_filename)
            ),
        },
        interpretation=[
            "Exploratory full-cohort analysis; source-only rank strata contain 166, 167 and 167 reports.",
            "Report latencies overlap under two in-flight reports and cannot be summed into job time.",
            "Each shared tensor batch contributes once to generation timers; scalar merges remain separate.",
            "Chunk-width exposure is a logical-call-weighted per-report measure, distinct from physical mean batch width.",
            "Timing repetitions are collapsed per report before length summaries; they are not independent reports or quality samples.",
            "Length associations and batching counters are descriptive, not causal effects or measured GPU idle time.",
            "Generated work and final stopping differ across shapes; this is not a fixed-work throughput or factual-quality comparison.",
        ],
    )
    output.mkdir(parents=True)
    _write_csv(output / "report-timings.csv", reports)
    _write_csv(output / "report-medians.csv", medians)
    _write_csv(output / "batch-runs.csv", runs)
    _write_csv(output / "batch-widths.csv", widths)
    _write_csv(output / "length-strata.csv", report["strata"])
    _write_csv(output / "length-bins.csv", report["bins"])
    (output / "analysis.json").write_text(json.dumps(report, indent=2) + "\n")
    return report
