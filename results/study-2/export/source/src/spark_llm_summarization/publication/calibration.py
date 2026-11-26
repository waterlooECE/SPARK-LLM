"""Supporting input-shape calibration and scalar-capacity publication assets."""

import json
from pathlib import Path

from spark_llm_summarization.artifacts import file_sha256
from spark_llm_summarization.experiments.calibration import validate_capacity
from .style import BRAND_COLORS, save_plot


def checked_calibration(root: Path, name: str) -> dict:
    """Bind single-run calibration values to compact originals and timing receipts."""
    directory = root / "evidence" / name
    manifest = json.loads((directory / "manifest.json").read_text())
    for field, prefix in (
        ("files", directory),
        ("original_members", directory / "original"),
    ):
        for member, expected in manifest[field].items():
            if file_sha256(prefix / member) != expected:
                raise ValueError(f"Changed calibration evidence: {name}/{member}")

    data = json.loads((directory / "analysis.json").read_text())
    expected_runs, expected_pairs = (
        (9, 12) if name == "input-volume-calibration" else (4, 3)
    )
    if (
        data["purpose"] != "calibration"
        or data["accepted_runs"] != expected_runs
        or len(data["observations"]) != expected_runs
        or data["document_count"] != 16
        or data["repetitions_per_condition"] != 1
        or data["acceptance"]["required_comparisons"] != expected_pairs
        or data["acceptance"]["assessed_comparisons"] != expected_pairs
        or data["acceptance"]["structural_validation"] != "pass"
        or data["campaign_id"] != manifest["campaign_id"]
    ):
        raise ValueError("Calibration scope, completeness or output checks differ")

    for run in data["observations"]:
        receipt = (
            directory / "original/attempts" / run["run_id"] / "attempt-0001/result"
        )
        timing = json.loads((receipt / "timing.json").read_text())
        config = json.loads((receipt / "resolved-config.json").read_text())
        elapsed = (timing["finish_monotonic_ns"] - timing["start_monotonic_ns"]) / 1e9
        if (
            abs(elapsed - run["complete_job_seconds"]) > 1e-8
            or config["chunking"]["max_source_tokens"] != run["chunk_source_tokens"]
            or config["batching"]["chunk_width"] != run["chunk_width"]
        ):
            raise ValueError(
                f"Calibration observation disagrees with receipt: {run['run_id']}"
            )

    return data


def checked_scalar_capacity(root: Path) -> list[dict]:
    """Validate original three-GPU forced-output proofs, distinct from natural timings."""
    directory = root / "evidence/large-scalar-capacity"
    manifest = json.loads((directory / "manifest.json").read_text())
    for member, expected in manifest["files"].items():
        if file_sha256(directory / member) != expected:
            raise ValueError(f"Changed scalar-capacity evidence: {member}")

    records = []
    for size in (18000, 20000, 24000):
        proof = json.loads((directory / f"s{size}.json").read_text())
        config = json.loads((directory / f"s{size}-config.json").read_text())
        validate_capacity(proof, config)
        if (
            config["chunking"]["max_source_tokens"] != size
            or proof["widths"] != [1]
            or len(proof["workers"]) != 3
        ):
            raise ValueError(
                "Scalar capacity must test the named size at width one on three GPUs"
            )

        peaks = {}
        for kind in ("chunk_batch", "longest_merge"):
            events = [
                event
                for worker in proof["workers"]
                for case in worker["records"]
                if case["kind"] == kind
                for event in case["events"]
                if event["event"] == "gpu_execution_finished"
            ]
            peaks[kind] = {
                key: max(event[key] for event in events)
                for key in ("peak_allocated_bytes", "peak_reserved_bytes")
            }
        records.append(dict(source_tokens=size, workers_passed=3, peaks=peaks))

    return records


def _write_table(
    output: Path, filename: str, headers: list[str], rows: list[list[str]]
) -> None:
    """Write one simple numeric table without changing its source records."""
    lines = [
        r"\begin{tabular}{" + "r" * len(headers) + "}",
        r"\toprule",
        " & ".join(headers) + r" \\",
        r"\midrule",
    ]
    lines.extend(" & ".join(row) + r" \\" for row in rows)
    lines.extend([r"\bottomrule", r"\end{tabular}"])
    (output / "tables" / filename).write_text("\n".join(lines) + "\n")


class CalibrationAssets:
    """Publish calibration as supporting observations without adding benchmark repetitions."""

    def __init__(self, root: Path, output: Path):
        self.root, self.output = root, output

    def render(self) -> None:
        import matplotlib.pyplot as plt

        volume = checked_calibration(self.root, "input-volume-calibration")
        scalar = checked_calibration(self.root, "large-scalar-calibration")
        capacity = checked_scalar_capacity(self.root)
        upper_seconds = max(
            200,
            1.1
            * max(
                run["complete_job_seconds"]
                for data in (volume, scalar)
                for run in data["observations"]
            ),
        )
        figure, axes = plt.subplots(1, 2, figsize=(8, 3.1), layout="constrained")
        baseline = next(
            run
            for run in volume["observations"]
            if run["chunk_source_tokens"] == 2048 and run["chunk_width"] == 1
        )
        axes[0].scatter(
            [2048],
            [baseline["complete_job_seconds"]],
            color="#000000",
            marker="D",
            label="Shared baseline",
            s=30,
            zorder=4,
        )
        for width_one, label, colour, marker in (
            (True, "One longer input", "blue", "o"),
            (False, "Several short inputs", "orange", "^"),
        ):
            runs = [baseline] + [
                run
                for run in volume["observations"]
                if (run["chunk_width"] == 1) == width_one and run != baseline
            ]
            runs.sort(key=lambda run: run["chunk_source_tokens"] * run["chunk_width"])
            source_tokens = [run["chunk_source_tokens"] * run["chunk_width"] for run in runs]
            timings = [run["complete_job_seconds"] for run in runs]
            axes[0].plot(
                source_tokens, timings, color=BRAND_COLORS[colour],
                linestyle="-" if width_one else "--",
                linewidth=1.5,
            )
            axes[0].scatter(
                source_tokens[1:], timings[1:], color=BRAND_COLORS[colour],
                marker=marker, s=18, label=label,
            )
        axes[0].set(
            title="(a) Input-shape calibration",
            xlabel="Nominal source tokens per full call",
            ylabel="Complete-job time (s)",
            xticks=(2048, 8192, 16384),
            ylim=(0, upper_seconds),
        )
        axes[0].legend(fontsize=7, frameon=False)
        runs = sorted(
            scalar["observations"], key=lambda run: run["chunk_source_tokens"]
        )
        source_tokens = [run["chunk_source_tokens"] for run in runs]
        timings = [run["complete_job_seconds"] for run in runs]
        axes[1].plot(
            source_tokens, timings, color=BRAND_COLORS["blue"], linewidth=1.5,
        )
        axes[1].scatter(
            source_tokens[1:], timings[1:], color=BRAND_COLORS["blue"], s=18,
        )
        axes[1].scatter(
            source_tokens[0], timings[0],
            color=BRAND_COLORS["black"], marker="D", s=30, zorder=4,
        )
        axes[1].set(
            title="(b) Separate larger-input calibration",
            xlabel="Source tokens per chunk (width one)",
            ylabel="Complete-job time (s)",
            xticks=(16384, 18000, 20000, 24000),
            ylim=(0, upper_seconds),
        )
        for axis in axes:
            axis.grid(alpha=0.2)
            axis.tick_params(axis="x", labelsize=8)
        save_plot(figure, self.output, "input-calibration")

        tables = {}
        for name, data in (("input-volume", volume), ("large-scalar", scalar)):
            rows = []
            for run in sorted(
                data["observations"],
                key=lambda run: (run["chunk_source_tokens"], run["chunk_width"]),
            ):
                rows.append(
                    [
                        f"{run['chunk_source_tokens']:,}",
                        str(run["chunk_width"]),
                        f"{run['complete_job_seconds']:.2f}",
                        f"{run['chunk_calls']}/{run['merge_calls']}",
                        f"{run['generated_tokens']:,}",
                        f"{run['mean_chunk_batch_width']:.2f}",
                    ]
                )
            headers = [
                "Source tokens",
                "Width",
                "Job time (s)",
                "Chunk/merge calls",
                "Generated tokens",
                "Mean width",
            ]
            tables[name] = [headers, *rows]
            _write_table(self.output, name + "-calibration.tex", headers, rows)

        headers = [
            "Source tokens",
            "Chunk allocated (GiB)",
            "Chunk reserved (GiB)",
            "Merge reserved (GiB)",
        ]
        rows = [
            [
                f"{record['source_tokens']:,}",
                f"{record['peaks']['chunk_batch']['peak_allocated_bytes'] / 2**30:.2f}",
                f"{record['peaks']['chunk_batch']['peak_reserved_bytes'] / 2**30:.2f}",
                f"{record['peaks']['longest_merge']['peak_reserved_bytes'] / 2**30:.2f}",
            ]
            for record in capacity
        ]
        tables["capacity"] = [headers, *rows]
        _write_table(self.output, "large-scalar-capacity.tex", headers, rows)
        sources = [
            "evidence/input-volume-calibration/analysis.json",
            "evidence/large-scalar-calibration/analysis.json",
            "evidence/large-scalar-capacity/manifest.json",
        ]
        payload = dict(
            purpose="supporting_calibration",
            source_sha256={name: file_sha256(self.root / name) for name in sources},
            input_volume=volume,
            large_scalar=scalar,
            capacity=capacity,
            tables=tables,
        )
        (self.output / "data/calibration_data.json").write_text(
            json.dumps(payload, indent=2) + "\n"
        )
