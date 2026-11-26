"""Chunk-size figures with explicit unavailable cells and unchanged raw receipts."""

import json
from pathlib import Path

from spark_llm_summarization.artifacts import file_sha256
from .style import BRAND_COLORS, plot_observed_range, save_plot


SIZES = (2048, 4096, 8192, 12288, 16384)


def checked_chunk_sizes(root: Path) -> dict:
    """Check compact evidence and each plotted runtime against its original receipt."""
    directory = root / "evidence/chunk-size-benchmark"
    manifest = json.loads((directory / "manifest.json").read_text())
    for name, expected in manifest["retained_files"].items():
        if file_sha256(directory / name) != expected:
            raise ValueError(f"Changed chunk-size analysis: {name}")

    for name, expected in manifest["original_members"].items():
        if file_sha256(directory / "original" / name) != expected:
            raise ValueError(f"Changed original chunk-size member: {name}")

    data = json.loads((directory / "analysis.json").read_text())
    expected = {
        (size, width, rep)
        for size in SIZES
        for width in (1, 2)
        for rep in (1, 2, 3)
        if (size, width) != (16384, 2)
    }
    actual = {
        (run["chunk_source_tokens"], run["chunk_width"], run["repetition"])
        for run in data["observations"]
    }
    if (
        actual != expected
        or len(data["observations"]) != len(expected)
        or data["campaign_id"] != manifest["campaign_id"]
        or data["run_states"] != {"success": 27, "failed": 1, "pending": 2}
        or data["acceptance"]["required_comparisons"] != 39
        or data["acceptance"]["assessed_comparisons"] != 33
        or data["acceptance"]["status"] != "fail"
    ):
        raise ValueError("Chunk-size publication scope or missing cells changed")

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
                f"Chunk-size observation disagrees with receipt: {run['run_id']}"
            )

    return data


class ChunkSizeAssets:
    """Publish a separate supporting cohort without changing historical registers."""

    def __init__(self, root: Path, output: Path):
        self.root, self.output = root, output

    def render(self) -> None:
        import matplotlib.pyplot as plt

        data = checked_chunk_sizes(self.root)
        figure, axes = plt.subplots(1, 2, figsize=(8, 3.2), layout="constrained")
        runtime_series = []
        for width, color, style, marker in (
            (1, "blue", "-", "o"),
            (2, "orange", "--", "^"),
        ):
            width_series = []
            for repetition in (1, 2, 3):
                runs = sorted(
                    (
                        run for run in data["observations"]
                        if run["chunk_width"] == width
                        and run["repetition"] == repetition
                    ),
                    key=lambda run: run["chunk_source_tokens"],
                )
                width_series.append(dict(
                    name=f"Width {width}, R{repetition}",
                    xValues=[run["chunk_source_tokens"] / 1024 for run in runs],
                    values=[run["complete_job_seconds"] for run in runs],
                ))

            plot_observed_range(
                axes[0], width_series[0]["xValues"],
                [row["values"] for row in width_series],
                color=BRAND_COLORS[color], line=style, marker=marker,
                label=f"Width {width}",
            )
            runtime_series.extend(width_series)

        paired_series = []
        comparisons = data["comparisons"]["batching_by_chunk_size"]
        for repetition in (1, 2, 3):
            values = [
                next(
                    pair["speedup"]
                    for pair in cell["repetitions"]
                    if pair["repetition"] == repetition
                )
                for cell in comparisons
                if cell["complete"]
            ]
            paired_series.append(dict(name=f"R{repetition}", values=values))

        plot_observed_range(
            axes[1], [2, 4, 8, 12], [row["values"] for row in paired_series],
            color=BRAND_COLORS["teal"],
        )
        axes[0].set(title="(a) Complete-job time", ylabel="Complete-job time (s)",
                    ylim=(140, 490))
        axes[0].annotate("Width 2: OOM", (16, 274), ha="right", fontsize=8)
        axes[0].legend(fontsize=8, frameon=False)
        axes[1].set(title="(b) Paired batching speedup",
                    ylabel="Width-one / width-two time", ylim=(0.7, 1.35))
        axes[1].axhline(1, color=BRAND_COLORS["gray"], linestyle=":", linewidth=1)
        axes[1].annotate("Break-even", (16, 1), xytext=(0, 4),
                         textcoords="offset points", ha="right", fontsize=8)

        for axis in axes:
            axis.set(
                xticks=[2, 4, 8, 12, 16], xlim=(1.25, 16.75),
                xlabel="Source tokens per chunk (×1,024)",
            )
            axis.grid(axis="y", alpha=0.2)

        save_plot(figure, self.output, "chunk-size-batching")

        table = [
            [
                "Source tokens/chunk",
                "Chunk/merge calls",
                "Generated tokens",
                "ROUGE-L w1/w2",
                "w2 reserved GiB",
            ]
        ]
        for size in SIZES:
            scalar = [
                run
                for run in data["observations"]
                if run["chunk_source_tokens"] == size and run["chunk_width"] == 1
            ]
            batched = [
                run
                for run in data["observations"]
                if run["chunk_source_tokens"] == size and run["chunk_width"] == 2
            ]
            run = scalar[0]
            if (
                len({r["summary_set_sha256"] for r in scalar}) != 1
                or len({r["summary_set_sha256"] for r in batched}) > 1
            ):
                raise ValueError(
                    "Table must represent identical output sets within conditions"
                )

            quality = f"{run['rouge_l_f1']:.4f}/" + (
                f"{batched[0]['rouge_l_f1']:.4f}" if batched else "--"
            )
            memory = (
                f"{max(r['pytorch_peak_reserved_bytes'] for r in batched) / 2**30:.2f}"
                if batched
                else "--"
            )
            table.append(
                [
                    f"{size:,}",
                    f"{run['chunk_calls']}/{run['merge_calls']}",
                    f"{run['generated_tokens']:,}",
                    quality,
                    memory,
                ]
            )

        lines = [
            r"\begin{tabular}{rrrrr}",
            r"\toprule",
            r"Source tokens & Chunk/merge & Generated & ROUGE-L & Width-two peak \\",
            r"per chunk & calls (w1) & tokens (w1) & w1/w2 & reserved (GiB) \\",
            r"\midrule",
        ]
        lines.extend(" & ".join(row) + r" \\" for row in table[1:])
        lines.extend([r"\bottomrule", r"\end{tabular}"])
        (self.output / "tables/chunk-size-batching.tex").write_text(
            "\n".join(lines) + "\n"
        )
        payload = dict(
            campaign_id=data["campaign_id"],
            source="evidence/chunk-size-benchmark/analysis.json",
            source_sha256=file_sha256(
                self.root / "evidence/chunk-size-benchmark/analysis.json"
            ),
            runtime_series=runtime_series,
            paired_series=paired_series,
            table=table,
            source_runs=[run["run_id"] for run in data["observations"]],
            acceptance=data["acceptance"],
            archive=json.loads(
                (self.root / "evidence/chunk-size-benchmark/manifest.json").read_text()
            )["archive"],
        )
        (self.output / "data/chunk_size_data.json").write_text(
            json.dumps(payload, indent=2) + "\n"
        )
