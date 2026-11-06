"""Build input-shape campaign receipts for CPU-only offline review checks."""

from collections import Counter
from copy import deepcopy
import json

from spark_llm_summarization.artifacts import file_sha256


def review_fixture(
    purpose="benchmark", kind="input_volume", *, benchmark_scope="retained"
):
    """Build small receipts while leaving physical run diagnostics to their own tests."""
    short_size, widths, repetitions, documents = 2000, (1, 16), 3, 48
    if purpose == "calibration":
        short_size, widths, repetitions, documents = 2048, (1, 2, 4, 6, 8), 1, 16
    elif benchmark_scope in {"large-ladder", "nebula-ladder"}:
        short_size, widths, documents = 2048, (1, 2, 4, 8, 12, 15), 500

    gpu_workers = 1 if benchmark_scope == "nebula-ladder" else 3
    shapes = {(short_size, width) for width in widths}
    shapes.update((short_size * width, 1) for width in widths)
    if kind == "scalar_chunk_size":
        shapes = {(size, 1) for size in (16384, 18000, 20000, 24000)}

    campaign_id = "fixture-input-shapes"
    runs, observations, raw_inputs = [], {}, {}
    planned_runs, attempt_records = [], []
    for repetition in range(1, repetitions + 1):
        for size, width in sorted(shapes):
            identifier = f"r{repetition:03}-s{size}-b{width}"
            attempt = f"attempts/{identifier}/attempt-0001"
            result = attempt + "/result"
            planned_run = dict(
                run_id=identifier,
                condition_id=f"s{size}-b{width}",
                repetition=repetition,
                order_index=len(runs),
            )
            runs.append(
                dict(
                    **planned_run,
                    result=result,
                    state="success",
                    attempt_count=1,
                    worker_memory_peaks={
                        "worker-a": dict(
                            pytorch_peak_allocated_bytes=100,
                            pytorch_peak_reserved_bytes=200,
                        ),
                        "worker-b": dict(
                            pytorch_peak_allocated_bytes=150,
                            pytorch_peak_reserved_bytes=300,
                        ),
                    },
                )
            )
            if gpu_workers == 1:
                runs[-1]["worker_memory_peaks"].pop("worker-b")

            observations[identifier] = dict(
                run_id=identifier,
                document_count=documents,
                gpu_workers=gpu_workers,
                partitions=12,
                policy="token_balanced",
                repetition=repetition,
                chunk_width=width,
            )
            raw_inputs[f"{result}/resolved-config.json"] = dict(
                chunking=dict(max_source_tokens=size)
            )
            raw_inputs[attempt + "/request.json"] = dict(
                campaign_id=campaign_id,
                run=planned_run,
                attempt_number=1,
                retried_outside_original_order=False,
            )
            raw_inputs[attempt + "/status.json"] = dict(success=True, exit_code=0)
            planned_runs.append(deepcopy(planned_run))
            attempt_records.append(
                dict(
                    run_id=identifier,
                    attempt="attempt-0001",
                    path=attempt,
                    state="success",
                    status=dict(success=True, exit_code=0),
                )
            )

    declarations = []
    for width in widths[1:]:
        declarations.extend(
            [
                (
                    "longer_input",
                    short_size * width,
                    (short_size, 1),
                    (short_size * width, 1),
                ),
                ("wider_batch", width, (short_size, 1), (short_size, width)),
                (
                    "equal_source_tokens",
                    short_size * width,
                    (short_size * width, 1),
                    (short_size, width),
                ),
            ]
        )

    if kind == "scalar_chunk_size":
        declarations = [
            ("longer_scalar_input", size, (16384, 1), (size, 1))
            for size in (18000, 20000, 24000)
        ]

    groups, comparisons = [], []
    for contrast_kind, level, baseline_shape, candidate_shape in declarations:
        pairs = []
        for repetition in range(1, repetitions + 1):
            baseline = f"r{repetition:03}-s{baseline_shape[0]}-b{baseline_shape[1]}"
            candidate = f"r{repetition:03}-s{candidate_shape[0]}-b{candidate_shape[1]}"
            pairs.append(
                dict(
                    repetition=repetition,
                    baseline=dict(run_id=baseline),
                    candidate=dict(run_id=candidate),
                    seconds_saved=10,
                    speedup=1.5,
                    processing_graph_equal=baseline_shape[0] == candidate_shape[0],
                )
            )
            comparisons.append(
                dict(
                    baseline_run=baseline,
                    candidate_run=candidate,
                    per_document=[dict(document_id="fixture-document")],
                )
            )

        group = dict(complete=True, repetitions=pairs)
        if kind == "scalar_chunk_size":
            group["source_tokens"] = level
        else:
            group.update(kind=contrast_kind, level=level)
        groups.append(group)

    report = dict(
        campaign_id=campaign_id,
        purpose=purpose,
        complete=True,
        run_states={"success": len(runs)},
        attempt_states={"success": len(runs)},
        runs=runs,
        attempts=attempt_records,
        **{kind: [dict(contrasts=groups)]},
    )
    quality = dict(
        campaign_id=campaign_id,
        purpose=purpose,
        runs=[dict(run_id=run["run_id"], result=run["result"]) for run in runs],
        attempts=deepcopy(report["attempts"]),
        comparisons=comparisons,
        acceptance=dict(
            status="inconclusive",
            structural_validation="pass",
            required_comparisons=len(comparisons),
            assessed_comparisons=len(comparisons),
            comparisons=[
                {key: value for key, value in pair.items() if key != "per_document"}
                for pair in comparisons
            ],
        ),
    )
    plan = dict(
        campaign_id=campaign_id,
        purpose=purpose,
        repetitions=repetitions,
        order=planned_runs,
    )
    if purpose == "benchmark" and benchmark_scope != "retained":
        plan["comparisons"] = [dict(kind="input_volume")]
        report["input_volume"][0].update(
            short_source_tokens=short_size,
            chunk_widths=list(widths),
        )

    return report, quality, plan, raw_inputs, observations


def add_retry(fixture, previous_state="failed"):
    """Retain the earlier attempt and select an explicitly requested later success."""
    report, quality, _, raw_inputs, _ = fixture
    run = report["runs"][0]
    index = next(
        index
        for index in reversed(range(len(report["attempts"])))
        if report["attempts"][index]["run_id"] == run["run_id"]
    )
    previous = report["attempts"][index]
    previous["state"] = previous_state
    old_path = previous["path"]
    success = previous_state in {"success", "excluded"}
    status = dict(success=success, exit_code=0 if success else 1)
    if previous_state == "interrupted":
        status.update(interrupted=True, exit_code=130)

    if previous_state == "unfinished":
        raw_inputs.pop(old_path + "/status.json")
        previous.pop("status")
    else:
        raw_inputs[old_path + "/status.json"] = status
        previous["status"] = deepcopy(status)

    if previous_state == "excluded":
        exclusion = dict(reason="Documented unrelated work")
        raw_inputs[old_path + "/exclusion.json"] = exclusion
        previous["exclusion"] = deepcopy(exclusion)

    number = run["attempt_count"] + 1
    path = f"attempts/{run['run_id']}/attempt-{number:04d}"
    request = deepcopy(raw_inputs[old_path + "/request.json"])
    request.update(attempt_number=number, retried_outside_original_order=True)
    if previous_state == "success":
        request["previous_attempt_revalidation_failure"] = dict(
            attempt=previous["attempt"],
            error="Previously accepted artifact was invalid",
        )
    raw_inputs[path + "/request.json"] = request
    raw_inputs[path + "/status.json"] = dict(success=True, exit_code=0)
    raw_inputs[path + "/result/resolved-config.json"] = deepcopy(
        raw_inputs[run["result"] + "/resolved-config.json"]
    )
    report["attempts"].insert(
        index + 1,
        dict(
            run_id=run["run_id"],
            attempt=f"attempt-{number:04d}",
            path=path,
            state="success",
            status=dict(success=True, exit_code=0),
        ),
    )
    report["attempt_states"] = dict(Counter(row["state"] for row in report["attempts"]))
    run.update(attempt_count=number, result=path + "/result")
    quality["attempts"] = deepcopy(report["attempts"])
    scored = next(row for row in quality["runs"] if row["run_id"] == run["run_id"])
    scored["result"] = run["result"]
    return run


def write_fixture(root, fixture, directory="benchmark"):
    """Write raw receipts and matching performance/quality provenance."""
    report, quality, plan, retained_inputs, _ = fixture
    campaign = root / "evidence" / directory
    raw_inputs = dict(retained_inputs, **{"plan.json": plan})
    for name, data in raw_inputs.items():
        path = campaign / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(data))

    inputs = {name: file_sha256(campaign / name) for name in raw_inputs}
    for suffix, name, data in (
        ("export", "campaign-summary.json", report),
        ("quality", "quality-report.json", quality),
    ):
        output = root / f"{directory}-{suffix}"
        output.mkdir(exist_ok=True)
        (output / name).write_text(json.dumps(data))
        provenance = dict(
            purpose=report["purpose"],
            campaign_id=report["campaign_id"],
            complete=True,
            input_files=inputs,
            output_files={name: file_sha256(output / name)},
        )
        (output / "provenance.json").write_text(json.dumps(provenance))
