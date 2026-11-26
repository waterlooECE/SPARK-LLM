"""Review completed input-shape calibration or the declared repeated benchmark."""

from collections import Counter
import csv
import json
from pathlib import Path
import shutil

from spark_llm_summarization.artifacts import (
    file_sha256,
    read_json,
    save_source_snapshot,
    write_new,
)
from .bundles import result_file_signatures
from .study_diagnostics import checked_inputs, run_observation


BENCHMARK_SCOPES = ("retained", "large-ladder", "nebula-ladder")


def _benchmark_design(scope: str) -> dict:
    """Name the supported benchmark shapes and directed scientific contrasts."""
    if scope not in BENCHMARK_SCOPES:
        raise ValueError("Choose a supported input-shape benchmark scope")

    short_size, widths, documents = 2000, (1, 16), 48
    if scope != "retained":
        short_size, widths, documents = 2048, (1, 2, 4, 8, 12, 15), 500

    shapes = {(short_size, width) for width in widths}
    shapes.update((short_size * width, 1) for width in widths)
    declarations = {}
    for width in widths[1:]:
        baseline, short_batch = (short_size, 1), (short_size, width)
        declarations["wider_batch", width] = (baseline, short_batch)
        scalar = (short_size * width, 1)
        declarations["longer_input", scalar[0]] = (baseline, scalar)
        declarations["equal_source_tokens", scalar[0]] = (scalar, short_batch)

    return dict(
        short_size=short_size,
        widths=widths,
        document_count=documents,
        gpu_workers=1 if scope == "nebula-ladder" else 3,
        shapes=shapes,
        declarations=declarations,
    )


def _review_scope(
    report: dict,
    quality: dict,
    plan: dict,
    purpose: str,
    *,
    benchmark_scope: str = "retained",
) -> tuple[str, set[tuple[int, int]], int, int, int]:
    """Require an explicitly selected calibration or benchmark design."""
    kinds = [kind for kind in ("input_volume", "scalar_chunk_size") if report.get(kind)]
    if len(kinds) != 1 or (purpose == "benchmark" and kinds != ["input_volume"]):
        raise ValueError("Review exactly one supported input-shape comparison")

    kind = kinds[0]
    shapes = {(size, 1) for size in (2048, 4096, 8192, 12288, 16384)}
    shapes.update((2048, width) for width in (2, 4, 6, 8))
    document_count, repetitions, expected_pairs = 16, 1, 12
    if kind == "scalar_chunk_size":
        shapes = {(size, 1) for size in (16384, 18000, 20000, 24000)}
        expected_pairs = 3
    elif purpose == "benchmark":
        design = _benchmark_design(benchmark_scope)
        shapes, document_count = design["shapes"], design["document_count"]
        repetitions, expected_pairs = 3, 3 * len(design["declarations"])

    expected_runs = len(shapes) * repetitions
    if (
        plan["purpose"] != purpose
        or report["purpose"] != purpose
        or quality["purpose"] != purpose
        or plan["campaign_id"] != report["campaign_id"]
        or plan["repetitions"] != repetitions
        or len(report["runs"]) != expected_runs
        or quality["acceptance"]["required_comparisons"] != expected_pairs
        or len(report[kind]) != 1
    ):
        raise ValueError(
            f"{purpose.capitalize()} run counts or declared output comparisons differ"
        )

    if purpose == "benchmark" and benchmark_scope != "retained":
        groups = [
            group
            for group in plan.get("comparisons", [])
            if group["kind"] == "input_volume"
        ]
        reported = report[kind][0]
        if len(groups) != 1:
            raise ValueError("Benchmark shape and unmatched-width declarations differ")

        for group in (groups[0], reported):
            declared = group.get("unmatched_batch_widths", [])
            if (
                not isinstance(declared, list)
                or any(type(width) is not int for width in declared)
                or declared
            ):
                raise ValueError(
                    "Benchmark shape and unmatched-width declarations differ"
                )

        if reported.get("short_source_tokens") != design["short_size"] or reported.get(
            "chunk_widths"
        ) != list(design["widths"]):
            raise ValueError("Benchmark shape and unmatched-width declarations differ")

    return kind, shapes, document_count, repetitions, expected_pairs


def _run_observations(campaign: Path, report: dict, quality: dict) -> list[dict]:
    """Attach source-length limits and maximum worker PyTorch memory to each run."""
    scores = {run["run_id"]: run for run in quality["runs"]}
    identifiers = {run["run_id"] for run in report["runs"]}
    if (
        len(identifiers) != len(report["runs"])
        or len(scores) != len(quality["runs"])
        or scores.keys() != identifiers
    ):
        raise ValueError(
            "Quality scoring must cover exactly the distinct accepted runs"
        )

    observations = []
    for run in report["runs"]:
        score = dict(scores[run["run_id"]], campaign_id=report["campaign_id"])
        observation = run_observation(campaign, run, score)
        observation["selected_result"] = run["result"]
        observation["attempt_count"] = run["attempt_count"]
        config = read_json(campaign / run["result"] / "resolved-config.json")
        observation["chunk_source_tokens"] = config["chunking"]["max_source_tokens"]
        for field in ("pytorch_peak_allocated_bytes", "pytorch_peak_reserved_bytes"):
            observation[field] = max(
                worker[field] for worker in run["worker_memory_peaks"].values()
            )
        observations.append(observation)

    return observations


def _validate_observations(
    observations: list[dict],
    shapes: set[tuple[int, int]],
    document_count: int,
    repetitions: int,
    *,
    gpu_workers: int = 3,
) -> None:
    """Require every shape and repetition with the declared GPU count and B/K12 controls."""
    expected = Counter(
        (size, width, repetition)
        for size, width in shapes
        for repetition in range(1, repetitions + 1)
    )
    observed = Counter(
        (run["chunk_source_tokens"], run["chunk_width"], run["repetition"])
        for run in observations
    )
    if observed != expected or any(
        run["document_count"] != document_count
        or run["gpu_workers"] != gpu_workers
        or run["partitions"] != 12
        or run["policy"] != "token_balanced"
        for run in observations
    ):
        raise ValueError(
            "Input shapes, repetitions, document counts or fixed execution controls differ"
        )


def _review_contrasts(
    report: dict,
    quality: dict,
    observations: list[dict],
    kind: str,
    purpose: str,
    repetitions: int,
    expected_pairs: int,
    *,
    benchmark_scope: str = "retained",
) -> list[dict]:
    """Keep benchmark groups intact and preserve the existing calibration row schema."""
    groups = report[kind][0]["contrasts"]
    if len(groups) * repetitions != expected_pairs:
        raise ValueError("Input-shape contrast count differs from the declared scope")

    declarations = {}
    if purpose == "benchmark":
        declarations = _benchmark_design(benchmark_scope)["declarations"]
        if {
            (contrast["kind"], contrast["level"]) for contrast in groups
        } != declarations.keys():
            raise ValueError("Benchmark contrasts must cover the declared input shapes")

    runs = {run["run_id"]: run for run in observations}
    expected_repetitions = set(range(1, repetitions + 1))
    matched_pairs = []
    contrasts = []
    for contrast in groups:
        pairs = contrast["repetitions"]
        if (
            not contrast["complete"]
            or len(pairs) != repetitions
            or {pair["repetition"] for pair in pairs} != expected_repetitions
        ):
            raise ValueError(
                "Every contrast needs accepted partners in every repetition"
            )

        for pair in pairs:
            baseline, candidate = (
                pair["baseline"]["run_id"],
                pair["candidate"]["run_id"],
            )
            if (
                baseline not in runs
                or candidate not in runs
                or baseline == candidate
                or runs[baseline]["repetition"] != pair["repetition"]
                or runs[candidate]["repetition"] != pair["repetition"]
            ):
                raise ValueError(
                    "A contrast names unknown or mismatched repetition partners"
                )

            if purpose == "benchmark":
                expected_shapes = declarations[contrast["kind"], contrast["level"]]
                actual_shapes = tuple(
                    (
                        runs[identifier]["chunk_source_tokens"],
                        runs[identifier]["chunk_width"],
                    )
                    for identifier in (baseline, candidate)
                )
                if actual_shapes != expected_shapes:
                    raise ValueError(
                        "A benchmark contrast changes its declared shape partners"
                    )

                if (
                    contrast["kind"] == "wider_batch"
                    and pair["processing_graph_equal"] is not True
                ):
                    raise ValueError(
                        "Batch width changed the short-input processing graph"
                    )

            matched_pairs.append((baseline, candidate))

        pair = pairs[0]
        contrasts.append(
            dict(
                kind=contrast.get("kind", "longer_scalar_input"),
                level=contrast["level"]
                if "level" in contrast
                else contrast["source_tokens"],
                baseline_run=pair["baseline"]["run_id"],
                candidate_run=pair["candidate"]["run_id"],
                seconds_saved=pair["seconds_saved"],
                speedup=pair["speedup"],
                processing_graph_equal=pair["processing_graph_equal"],
            )
        )

    if len(set(matched_pairs)) != expected_pairs:
        raise ValueError("Input-shape contrasts must name distinct matched pairs")

    for pairs in (quality["comparisons"], quality["acceptance"]["comparisons"]):
        scored_pairs = [(pair["baseline_run"], pair["candidate_run"]) for pair in pairs]
        if len(scored_pairs) != expected_pairs or set(scored_pairs) != set(
            matched_pairs
        ):
            raise ValueError(
                "Quality comparisons must cover every declared contrast pair"
            )

    return groups if purpose == "benchmark" else contrasts


def analyze_input_volume(
    root: Path | None,
    output: Path,
    *,
    purpose: str = "calibration",
    benchmark_scope: str = "retained",
    campaign: Path | None = None,
    export: Path | None = None,
    quality: Path | None = None,
) -> dict:
    """Review a supported design using either named or explicit input directories.

    With explicit campaign, export and quality paths, ``root`` may be ``None``.
    Otherwise, the named directories under ``root`` retain their existing layout.
    Every selected analysis must refer to the same unchanged campaign inputs.
    """
    if purpose not in {"calibration", "benchmark"}:
        raise ValueError(
            "Input-shape reviews require calibration or benchmark evidence"
        )

    if benchmark_scope not in BENCHMARK_SCOPES or (
        purpose != "benchmark" and benchmark_scope != "retained"
    ):
        raise ValueError(
            "Select a supported benchmark scope only for benchmark reviews"
        )

    explicit_paths = (campaign, export, quality)
    if any(path is not None for path in explicit_paths) and not all(
        path is not None for path in explicit_paths
    ):
        raise ValueError("Provide campaign, export and quality directories together")

    if root is None and campaign is None:
        raise ValueError("Provide an analysis root or explicit input directories")

    root = Path(root).resolve() if root is not None else Path.cwd()
    campaign = Path(campaign or root / "evidence" / purpose).resolve()
    export = Path(export or root / f"{purpose}-export").resolve()
    quality_directory = Path(quality or root / f"{purpose}-quality").resolve()
    output = Path(output).resolve()
    protected = (root / "evidence", campaign, export, quality_directory)
    if output.exists() or any(output.is_relative_to(path) for path in protected):
        raise ValueError("Use a new review directory outside retained evidence")

    signatures = result_file_signatures(campaign)
    report, quality_report, provenance = checked_inputs(
        root,
        purpose,
        purpose=purpose,
        campaign_directory=campaign,
        export_directory=export,
        quality_directory=quality_directory,
        allow_retries=True,
    )
    plan = read_json(campaign / "plan.json")
    kind, shapes, document_count, repetitions, expected_pairs = _review_scope(
        report, quality_report, plan, purpose, benchmark_scope=benchmark_scope
    )
    observations = _run_observations(campaign, report, quality_report)
    gpu_workers = 3
    if purpose == "benchmark":
        gpu_workers = _benchmark_design(benchmark_scope)["gpu_workers"]

    _validate_observations(
        observations, shapes, document_count, repetitions, gpu_workers=gpu_workers
    )
    contrasts = _review_contrasts(
        report,
        quality_report,
        observations,
        kind,
        purpose,
        repetitions,
        expected_pairs,
        benchmark_scope=benchmark_scope,
    )

    interpretation = "Single timings on sixteen disjoint calibration reports. Descriptive configuration observations, not repeated benchmark estimates or evidence of an optimal setting. Larger chunks change generated work; changed text does not establish quality preservation. All accepted runs are retained."
    if purpose == "benchmark":
        interpretation = "Three matched repetitions on forty-eight benchmark reports. Equal nominal source tokens per full call do not imply equal generated work, padding, memory or summary quality. Timing ratios retain their named baseline and candidate. Changed text does not establish quality preservation. All accepted runs are retained."
        if benchmark_scope != "retained":
            interpretation = (
                f"Three matched repetitions on {document_count:,} benchmark reports. "
                "Equal nominal source tokens per full call do not imply equal "
                "generated work, padding, memory or summary quality. Timing ratios "
                "retain their named baseline and candidate. Changed text does not "
                "establish quality preservation. All accepted runs are retained."
            )

    if report["retry_disclosures"]:
        interpretation += (
            " Retried runs use their final accepted attempt outside the original "
            "randomized position; every earlier attempt remains disclosed."
        )

    data = dict(
        format_version=1,
        purpose=purpose,
        campaign_id=report["campaign_id"],
        accepted_runs=len(observations),
        document_count=document_count,
        repetitions_per_condition=repetitions,
        observations=observations,
        attempts=report["attempts"],
        retry_disclosures=report["retry_disclosures"],
        contrasts=contrasts,
        acceptance=quality_report["acceptance"],
        quality_comparisons=[
            {key: value for key, value in pair.items() if key != "per_document"}
            for pair in quality_report["comparisons"]
        ],
        interpretation=interpretation,
    )
    if purpose == "benchmark" and benchmark_scope != "retained":
        data["benchmark_scope"] = benchmark_scope

    output.mkdir(parents=True)
    save_source_snapshot(output)
    script_snapshot = output / "source/scripts/analyze_input_volume.py"
    script_snapshot.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(
        Path(__file__).resolve().parents[3] / "scripts/analyze_input_volume.py",
        script_snapshot,
    )
    write_new(output / "analysis.json", data)
    with (output / "runs.csv").open("x", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(observations[0]))
        writer.writeheader()
        writer.writerows(
            {
                key: json.dumps(value) if isinstance(value, (dict, list)) else value
                for key, value in run.items()
            }
            for run in observations
        )

    for name, expected_hash in provenance["input_files"].items():
        if file_sha256(campaign / name) != expected_hash:
            raise ValueError(f"Input changed during {purpose} analysis: {name}")

    if result_file_signatures(campaign) != signatures:
        raise ValueError(f"Input changed during {purpose} analysis")

    write_new(
        output / "provenance.json",
        dict(
            input_files=provenance["input_files"],
            quality_report_sha256=file_sha256(
                quality_directory / "quality-report.json"
            ),
            source_sha256=file_sha256(Path(__file__)),
            output_files={
                name: file_sha256(output / name)
                for name in ("analysis.json", "runs.csv")
            },
        ),
    )
    return data


def analyze_input_volume_calibration(root: Path, output: Path) -> dict:
    """Preserve the calibration entry point and its single-timing output schema."""
    return analyze_input_volume(root, output, purpose="calibration")
