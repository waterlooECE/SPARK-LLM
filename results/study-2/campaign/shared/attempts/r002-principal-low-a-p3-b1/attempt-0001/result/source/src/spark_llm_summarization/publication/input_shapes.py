"""Repeated input-shape observations with unchanged timing and work receipts."""

import hashlib
import json
import math
from pathlib import Path
from statistics import median

from spark_llm_summarization.artifacts import file_sha256
from spark_llm_summarization.experiments.sensitivity import chunk_batch_evidence
from .style import BRAND_COLORS, save_plot


CAMPAIGN_ID = "a29b08707fe3b39580df"
EVIDENCE = Path("evidence/input-shape-benchmark")
SHAPES = ((2000, 1), (2000, 16), (32000, 1))
REPETITIONS = (1, 2, 3)
CONTRASTS = (
    ("longer_input", 32000, SHAPES[0], SHAPES[2]),
    ("wider_batch", 16, SHAPES[0], SHAPES[1]),
    ("equal_source_tokens", 32000, SHAPES[2], SHAPES[1]),
)
SHAPE_COLORS = tuple(BRAND_COLORS[name] for name in ("blue", "orange", "green"))
MARKERS = ("o", "s", "^")


def _same_number(actual: float, expected: float) -> bool:
    return math.isfinite(actual) and math.isclose(
        actual, expected, rel_tol=1e-10, abs_tol=1e-8
    )


def _check_comparisons(data: dict, requirements: dict, runs: dict) -> None:
    """Require all declared output checks while preserving inconclusive quality."""
    expected_pairs = set()
    for _, _, baseline_shape, candidate_shape in CONTRASTS:
        for repetition in REPETITIONS:
            expected_pairs.add(
                (
                    runs[*baseline_shape, repetition]["run_id"],
                    runs[*candidate_shape, repetition]["run_id"],
                )
            )

    acceptance = data["acceptance"]
    if (
        acceptance["required_comparisons"] != 9
        or acceptance["assessed_comparisons"] != 9
        or acceptance["structural_validation"] != "pass"
        or requirements["campaign_id"] != CAMPAIGN_ID
        or len(requirements["comparisons"]) != 9
        or {tuple(pair) for pair in requirements["comparisons"]} != expected_pairs
    ):
        raise ValueError(
            "Input-shape publication needs all nine declared output checks"
        )

    for name in ("comparisons", "quality_comparisons"):
        comparisons = acceptance[name] if name == "comparisons" else data[name]
        actual_pairs = {
            (pair["baseline_run"], pair["candidate_run"]) for pair in comparisons
        }
        if len(comparisons) != 9 or actual_pairs != expected_pairs:
            raise ValueError("Input-shape output comparisons omit or replace a pair")

        if any(pair["document_count"] != 48 for pair in comparisons):
            raise ValueError("Input-shape output comparisons must cover 48 documents")

    if any(
        pair["structural_validation"] != "pass" for pair in acceptance["comparisons"]
    ):
        raise ValueError("Input-shape output comparisons are not structurally valid")


def _check_contrasts(data: dict, runs: dict) -> None:
    """Bind every paired ratio and work count to the same accepted repetition."""
    contrasts = {contrast["kind"]: contrast for contrast in data["contrasts"]}
    if len(data["contrasts"]) != 3 or set(contrasts) != {
        kind for kind, *_ in CONTRASTS
    }:
        raise ValueError("Input-shape publication needs exactly three contrasts")

    for kind, level, baseline_shape, candidate_shape in CONTRASTS:
        contrast = contrasts[kind]
        pairs = {pair["repetition"]: pair for pair in contrast["repetitions"]}
        if (
            contrast["level"] != level
            or contrast["complete"] is not True
            or len(contrast["repetitions"]) != 3
            or set(pairs) != set(REPETITIONS)
        ):
            raise ValueError(f"Incomplete input-shape contrast: {kind}")

        for repetition, pair in pairs.items():
            baseline = runs[*baseline_shape, repetition]
            candidate = runs[*candidate_shape, repetition]
            for label, run in (("baseline", baseline), ("candidate", candidate)):
                cell = pair[label]
                if (
                    cell["run_id"] != run["run_id"]
                    or cell["chunk_source_tokens"] != run["chunk_source_tokens"]
                    or cell["requested_chunk_width"] != run["chunk_width"]
                    or not _same_number(
                        cell["complete_job_seconds"], run["complete_job_seconds"]
                    )
                    or any(
                        cell["work"][field] != run[field]
                        for field in ("chunk_calls", "merge_calls", "generated_tokens")
                    )
                ):
                    raise ValueError(f"Input-shape contrast disagrees with run: {kind}")

            expected_ratio = (
                baseline["complete_job_seconds"] / candidate["complete_job_seconds"]
            )
            expected_saving = (
                baseline["complete_job_seconds"] - candidate["complete_job_seconds"]
            )
            if (
                not _same_number(pair["speedup"], expected_ratio)
                or not _same_number(pair["seconds_saved"], expected_saving)
                or pair["processing_graph_equal"] != (kind == "wider_batch")
            ):
                raise ValueError(f"Input-shape paired ratio or graph differs: {kind}")


def _check_work_receipt(receipt: Path, run: dict) -> None:
    """Bind table work, realized width, memory and output identity to original records."""
    metrics = json.loads((receipt / "metrics.json").read_text())
    accepted = json.loads((receipt / "accepted.json").read_text())
    summary_hash = hashlib.sha256(
        json.dumps(accepted["summaries"], sort_keys=True).encode()
    ).hexdigest()
    batches = chunk_batch_evidence(metrics, run["chunk_width"])
    physical_batches = sum(batches["chunk_batch_histogram"].values())
    if (
        accepted["success"] is not True
        or accepted["mode"] != "benchmark"
        or accepted["document_count"] != 48
        or accepted["source_tokens"] != run["source_tokens"]
        or len(accepted["summaries"]) != 48
        or summary_hash != run["summary_set_sha256"]
        or metrics["document_count"] != 48
        or metrics["source_tokens"] != run["source_tokens"]
        or metrics["allocated_gpus"] != 3
        or not _same_number(
            metrics["complete_job_seconds"], run["complete_job_seconds"]
        )
        or any(
            metrics["work"][field] != run[field]
            for field in ("chunk_calls", "merge_calls", "generated_tokens")
        )
        or any(
            max(worker[field] for worker in metrics["workers"].values()) != run[field]
            for field in ("pytorch_peak_allocated_bytes", "pytorch_peak_reserved_bytes")
        )
        or batches["chunk_batch_histogram"] != run["chunk_batch_histogram"]
        or physical_batches != run["physical_chunk_batches"]
        or not _same_number(
            run["mean_chunk_batch_width"], run["chunk_calls"] / physical_batches
        )
    ):
        raise ValueError(f"Input-shape work, output or memory differs: {run['run_id']}")

    rates = _complete_job_rates(run)
    for field in (
        "documents_per_second",
        "source_tokens_per_second",
        "documents_per_allocated_gpu_hour",
    ):
        if not _same_number(
            metrics.get(field, math.nan), rates[field]
        ) or not _same_number(run.get(field, math.nan), rates[field]):
            raise ValueError(f"Input-shape throughput differs: {run['run_id']}/{field}")


def checked_input_shapes(root: Path) -> dict:
    """Check compact benchmark evidence and bind all nine times to original receipts."""
    directory = root / EVIDENCE
    manifest = json.loads((directory / "manifest.json").read_text())
    if (
        manifest["format_version"] != 1
        or manifest["purpose"] != "benchmark"
        or manifest["campaign_id"] != CAMPAIGN_ID
        or not {"analysis.json", "required-pairs.json"}.issubset(manifest["files"])
        or "plan.json" not in manifest["original_members"]
    ):
        raise ValueError("Input-shape manifest scope or required source hashes differ")

    for field, prefix in (
        ("files", directory),
        ("original_members", directory / "original"),
    ):
        for name, expected in manifest[field].items():
            if file_sha256(prefix / name) != expected:
                raise ValueError(f"Changed input-shape evidence: {name}")

    data = json.loads((directory / "analysis.json").read_text())
    runs = {
        (run["chunk_source_tokens"], run["chunk_width"], run["repetition"]): run
        for run in data["observations"]
    }
    expected = {(*shape, repetition) for shape in SHAPES for repetition in REPETITIONS}
    if (
        data["format_version"] != 1
        or data["purpose"] != "benchmark"
        or data["campaign_id"] != CAMPAIGN_ID
        or data["accepted_runs"] != 9
        or len(data["observations"]) != 9
        or len({run["run_id"] for run in data["observations"]}) != 9
        or set(runs) != expected
        or data["document_count"] != 48
        or data["repetitions_per_condition"] != 3
    ):
        raise ValueError("Input-shape benchmark shapes, scope or repetitions differ")

    plan = json.loads((directory / "original/plan.json").read_text())
    if (
        plan["campaign_id"] != CAMPAIGN_ID
        or plan["purpose"] != "benchmark"
        or plan["repetitions"] != 3
    ):
        raise ValueError("Input-shape benchmark differs from its frozen plan")

    for run in runs.values():
        member = f"attempts/{run['run_id']}/attempt-0001/result"
        if any(
            f"{member}/{name}" not in manifest["original_members"]
            for name in (
                "timing.json",
                "resolved-config.json",
                "metrics.json",
                "accepted.json",
            )
        ):
            raise ValueError(f"Unhashed input-shape run receipt: {run['run_id']}")

        receipt = directory / "original" / member
        timing = json.loads((receipt / "timing.json").read_text())
        config = json.loads((receipt / "resolved-config.json").read_text())
        elapsed = (timing["finish_monotonic_ns"] - timing["start_monotonic_ns"]) / 1e9
        if (
            elapsed <= 0
            or not _same_number(run["complete_job_seconds"], elapsed)
            or not _same_number(timing["complete_job_seconds"], elapsed)
            or config["chunking"]["max_source_tokens"] != run["chunk_source_tokens"]
            or config["batching"]["chunk_width"] != run["chunk_width"]
            or config["execution"]["partitions"] != run["partitions"]
            or config["execution"]["gpu_workers"] != run["gpu_workers"]
            or config["execution"]["partition_policy"] != run["policy"]
            or run["document_count"] != 48
            or run["partitions"] != 12
            or run["gpu_workers"] != 3
            or run["policy"] != "token_balanced"
        ):
            raise ValueError(
                f"Input-shape observation disagrees with receipt: {run['run_id']}"
            )

        _check_work_receipt(receipt, run)

    requirements = json.loads((directory / "required-pairs.json").read_text())
    if data["acceptance"]["requirements_sha256"] != file_sha256(
        directory / "required-pairs.json"
    ):
        raise ValueError("Input-shape acceptance used different declared output pairs")

    _check_comparisons(data, requirements, runs)
    _check_contrasts(data, runs)
    return data


def _format_repetitions(values: list, format_value) -> str:
    """Keep differing generated work visible rather than selecting a repetition."""
    formatted = [format_value(value) for value in values]
    return formatted[0] if len(set(formatted)) == 1 else "/".join(formatted)


def _complete_job_rates(run: dict) -> dict[str, float]:
    elapsed = run["complete_job_seconds"]
    return {
        "documents_per_second": run["document_count"] / elapsed,
        "source_tokens_per_second": run["source_tokens"] / elapsed,
        "generated_tokens_per_second": run["generated_tokens"] / elapsed,
        "documents_per_allocated_gpu_hour": (
            3600 * run["document_count"] / (run["gpu_workers"] * elapsed)
        ),
    }


def input_shape_throughput(data: dict) -> dict:
    """Derive useful-work rates from checked complete-job times and retained work.

    Keep every repetition. Generated-token rates have a complete-job denominator,
    rather than kernel or model-generation time, and the shapes generate different
    amounts of work. No GPU-count scaling baseline is implied by these rates.
    """
    observations = []
    for run in sorted(
        data["observations"],
        key=lambda run: (
            run["chunk_source_tokens"],
            run["chunk_width"],
            run["repetition"],
        ),
    ):
        observation = {
            field: run[field]
            for field in (
                "run_id",
                "chunk_source_tokens",
                "chunk_width",
                "repetition",
                "complete_job_seconds",
                "document_count",
                "source_tokens",
                "generated_tokens",
                "gpu_workers",
            )
        }
        observation.update(_complete_job_rates(run))
        observations.append(observation)

    table = [
        [
            "Source tokens × width",
            "Reports/s",
            "Generated tokens/s",
            "Reports/allocated GPU-hour",
        ]
    ]
    columns = (
        ("documents_per_second", ".4f"),
        ("generated_tokens_per_second", ".1f"),
        ("documents_per_allocated_gpu_hour", ".1f"),
    )
    for shape in SHAPES:
        runs = [
            run
            for run in observations
            if (run["chunk_source_tokens"], run["chunk_width"]) == shape
        ]
        row = [f"{shape[0]:,} × {shape[1]}"]
        for field, precision in columns:
            values = [run[field] for run in runs]
            row.append(
                f"{median(values):{precision}}\n"
                f"[{min(values):{precision}}, {max(values):{precision}}]"
            )
        table.append(row)

    return dict(
        observations=observations,
        table=table,
        formulas={
            "documents_per_second": "document_count / complete_job_seconds",
            "source_tokens_per_second": "source_tokens / complete_job_seconds",
            "generated_tokens_per_second": "generated_tokens / complete_job_seconds",
            "documents_per_allocated_gpu_hour": (
                "3600 * document_count / (gpu_workers * complete_job_seconds)"
            ),
        },
        interpretation=(
            "Cells show median [observed minimum, maximum] over three timings. "
            "All rates include complete-job startup, preparation and validation. "
            "Generated-token rates are not GPU-kernel throughput and compare "
            "different generated work. Reports per allocated GPU-hour is useful "
            "work normalized by the three allocated GPUs, not measured GPU utilization."
        ),
    )


def _table(data: dict) -> list[list[str]]:
    table = [
        [
            "Source tokens × width",
            "R1 (s)",
            "R2 (s)",
            "R3 (s)",
            "Chunk/merge calls",
            "Generated tokens",
            "Mean width",
            "Peak reserved (GiB)",
        ]
    ]
    for shape in SHAPES:
        runs = sorted(
            (
                run
                for run in data["observations"]
                if (run["chunk_source_tokens"], run["chunk_width"]) == shape
            ),
            key=lambda run: run["repetition"],
        )
        calls = [(run["chunk_calls"], run["merge_calls"]) for run in runs]
        generated = [run["generated_tokens"] for run in runs]
        widths = [run["mean_chunk_batch_width"] for run in runs]
        mean_width = f"{min(widths):.2f}"
        if max(widths) != min(widths):
            mean_width += f"--{max(widths):.2f}"

        table.append(
            [
                f"{shape[0]:,} × {shape[1]}",
                *(f"{run['complete_job_seconds']:.2f}" for run in runs),
                _format_repetitions(calls, lambda value: f"{value[0]}/{value[1]}"),
                _format_repetitions(generated, lambda value: f"{value:,}"),
                mean_width,
                f"{max(run['pytorch_peak_reserved_bytes'] for run in runs) / 2**30:.2f}",
            ]
        )

    return table


class InputShapeAssets:
    """Render raw repetitions and paired ratios without implying equal generated work."""

    def __init__(self, root: Path, output: Path):
        self.root, self.output = root, output

    def render(self) -> None:
        import matplotlib.pyplot as plt
        from matplotlib.lines import Line2D

        data = checked_input_shapes(self.root)
        runs = {
            (run["chunk_source_tokens"], run["chunk_width"], run["repetition"]): run
            for run in data["observations"]
        }
        contrasts = {contrast["kind"]: contrast for contrast in data["contrasts"]}
        figure, axes = plt.subplots(1, 2, figsize=(7.1, 3.2), layout="constrained")
        runtime_series, paired_series = [], []
        for repetition, marker in zip(REPETITIONS, MARKERS, strict=True):
            values = [
                runs[*shape, repetition]["complete_job_seconds"] for shape in SHAPES
            ]
            paired = [
                next(
                    pair
                    for pair in contrasts[kind]["repetitions"]
                    if pair["repetition"] == repetition
                )
                for kind, *_ in CONTRASTS
            ]
            ratios = [pair["speedup"] for pair in paired]
            positions = [index + (repetition - 2) * 0.13 for index in range(3)]
            for axis, observations in zip(axes, (values, ratios), strict=True):
                axis.scatter(
                    positions,
                    observations,
                    c=SHAPE_COLORS,
                    marker=marker,
                    s=33,
                    edgecolors="white",
                    linewidths=0.35,
                    zorder=3,
                )

            runtime_series.append(
                dict(
                    name=f"R{repetition}",
                    xValues=[0, 1, 2],
                    values=values,
                    run_ids=[runs[*shape, repetition]["run_id"] for shape in SHAPES],
                )
            )
            paired_series.append(
                dict(
                    name=f"R{repetition}",
                    xValues=[0, 1, 2],
                    values=ratios,
                    baseline_runs=[pair["baseline"]["run_id"] for pair in paired],
                    candidate_runs=[pair["candidate"]["run_id"] for pair in paired],
                )
            )

        for axis, series in zip(axes, (runtime_series, paired_series), strict=True):
            for index, color in enumerate(SHAPE_COLORS):
                values = [row["values"][index] for row in series]
                axis.plot(
                    [index, index],
                    [min(values), max(values)],
                    color=color,
                    alpha=0.55,
                    linewidth=1.1,
                    zorder=1,
                )
            axis.set_xlim(-0.4, 2.4)
            axis.grid(axis="y", alpha=0.18)
            axis.tick_params(labelsize=8)

        axes[0].set(
            title="(a) Complete-job time",
            ylabel="Complete-job time (s)",
            xticks=range(3),
            xticklabels=("2,000 × 1", "2,000 × 16", "32,000 × 1"),
            xlabel="Source tokens per chunk × requested width",
            ylim=(0, max(run["complete_job_seconds"] for run in runs.values()) * 1.17),
        )
        axes[1].axhline(1, color=BRAND_COLORS["gray"], linestyle=":", linewidth=1)
        axes[1].set(
            title="(b) Paired complete-job time ratios",
            ylabel="Baseline / candidate time",
            xticks=range(3),
            xticklabels=(
                "2,000 × 1 /\n32,000 × 1",
                "2,000 × 1 /\n2,000 × 16",
                "32,000 × 1 /\n2,000 × 16",
            ),
            xlabel="Baseline shape / candidate shape",
        )
        handles = [
            Line2D(
                [],
                [],
                color=BRAND_COLORS["black"],
                linestyle="none",
                marker=marker,
                markersize=4,
                label=f"R{repetition}",
            )
            for repetition, marker in zip(REPETITIONS, MARKERS, strict=True)
        ]
        axes[0].legend(
            handles=handles, ncol=3, fontsize=8, frameon=False, loc="upper right"
        )
        for axis in axes:
            axis.set_title(axis.get_title(), fontsize=10)
            axis.xaxis.label.set_size(8)
            axis.yaxis.label.set_size(9)

        for name in ("figures", "tables", "data"):
            (self.output / name).mkdir(parents=True, exist_ok=True)

        with plt.rc_context({"svg.hashsalt": "llm-summarization-publication"}):
            save_plot(figure, self.output, "input-shape-comparison")

        table = _table(data)
        lines = [
            r"\begin{tabular}{rrrrrrrr}",
            r"\toprule",
            r"Source tokens & \multicolumn{3}{c}{Complete-job time (s)} & Chunk/merge & Generated & Mean & Peak reserved \\",
            r"$\times$ width & R1 & R2 & R3 & calls & tokens & width & (GiB) \\",
            r"\midrule",
        ]
        lines.extend(
            " & ".join(value.replace("×", r"$\times$") for value in row) + r" \\"
            for row in table[1:]
        )
        lines.extend([r"\bottomrule", r"\end{tabular}"])
        (self.output / "tables/input-shape-comparison.tex").write_text(
            "\n".join(lines) + "\n"
        )

        throughput = input_shape_throughput(data)
        lines = [
            r"\begin{tabular}{rrrr}",
            r"\toprule",
            r"Source tokens & Reports/s & Generated & Reports/allocated \\",
            r"$\times$ width & & tokens/s & GPU-hour \\",
            r"\midrule",
        ]
        for row in throughput["table"][1:]:
            shape = row[0].replace("×", r"$\times$")
            cells = [
                r"\shortstack[r]{" + value.replace("\n", r"\\{}") + "}"
                for value in row[1:]
            ]
            lines.append(" & ".join([shape, *cells]) + r" \\[3pt]")
        lines.extend([r"\bottomrule", r"\end{tabular}"])
        (self.output / "tables/input-shape-throughput.tex").write_text(
            "\n".join(lines) + "\n"
        )

        directory = self.root / EVIDENCE
        manifest = json.loads((directory / "manifest.json").read_text())
        sources = [EVIDENCE / "manifest.json"]
        sources.extend(EVIDENCE / name for name in manifest["files"])
        sources.extend(
            EVIDENCE / "original" / name for name in manifest["original_members"]
        )
        source_hashes = {
            str(name): file_sha256(self.root / name) for name in sorted(sources)
        }
        source_hashes["src/spark_llm_summarization/publication/input_shapes.py"] = (
            file_sha256(Path(__file__))
        )
        payload = dict(
            format_version=1,
            purpose="benchmark",
            campaign_id=data["campaign_id"],
            source=str(EVIDENCE / "analysis.json"),
            source_sha256=source_hashes,
            archive=manifest["archive"],
            runtime_categories=["2,000 × 1", "2,000 × 16", "32,000 × 1"],
            paired_categories=[
                "Short scalar / long scalar",
                "Short scalar / short batch",
                "Long scalar / short batch",
            ],
            runtime_series=runtime_series,
            paired_series=paired_series,
            table=table,
            throughput=throughput,
            table_notes="Calls and generated tokens list R1/R2/R3 if unequal. Mean width spans the observed range; reserved memory is the maximum over repetitions. Ranges are observed values, not confidence intervals.",
            observations=data["observations"],
            source_runs=[
                runs[*shape, repetition]["run_id"]
                for shape in SHAPES
                for repetition in REPETITIONS
            ],
            acceptance=data["acceptance"],
            quality_comparisons=data["quality_comparisons"],
        )
        (self.output / "data/input_shape_data.json").write_text(
            json.dumps(payload, indent=2) + "\n"
        )
