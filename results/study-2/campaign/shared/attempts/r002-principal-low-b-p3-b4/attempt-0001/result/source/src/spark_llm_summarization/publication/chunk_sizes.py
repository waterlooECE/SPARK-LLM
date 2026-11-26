"""Chunk-size figures with explicit unavailable cells and unchanged raw receipts."""

import json
from pathlib import Path

from spark_llm_summarization.artifacts import file_sha256
from .style import BRAND_COLORS, REPETITION_COLORS, save_plot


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
        for width, colour in ((1, "blue"), (2, "orange")):
            for repetition, marker in zip((1, 2, 3), ("o", "s", "^")):
                runs = sorted(
                    (
                        run
                        for run in data["observations"]
                        if run["chunk_width"] == width
                        and run["repetition"] == repetition
                    ),
                    key=lambda run: run["chunk_source_tokens"],
                )
                positions = [SIZES.index(run["chunk_source_tokens"]) for run in runs]
                values = [run["complete_job_seconds"] for run in runs]
                axes[0].scatter(
                    [
                        value + (repetition - 2) * 0.06 + (width - 1.5) * 0.18
                        for value in positions
                    ],
                    values,
                    color=BRAND_COLORS[colour],
                    marker=marker,
                    s=26,
                    label=f"Width {width}, R{repetition}",
                )
                runtime_series.append(
                    dict(
                        name=f"Width {width}, R{repetition}",
                        xValues=[run["chunk_source_tokens"] / 1024 for run in runs],
                        values=values,
                    )
                )

        axes[0].set(
            xticks=range(5),
            xticklabels=("2,048", "4,096", "8,192", "12,288", "16,384"),
            ylabel="Complete-job time (s)",
            xlabel="Source tokens per chunk",
            title="(a) Complete-job time",
            ylim=(140, 490),
        )
        axes[0].tick_params(axis="x", labelsize=8)
        axes[0].legend(fontsize=7, ncol=2, frameon=False)
        axes[0].text(4, 275, "Width 2:\nOOM", ha="center", fontsize=9)

        paired_series = []
        comparisons = data["comparisons"]["batching_by_chunk_size"]
        for repetition, colour, marker in zip(
            (1, 2, 3), REPETITION_COLORS, ("o", "s", "^")
        ):
            values = [
                next(
                    pair["speedup"]
                    for pair in cell["repetitions"]
                    if pair["repetition"] == repetition
                )
                for cell in comparisons
                if cell["complete"]
            ]
            axes[1].scatter(
                [i + (repetition - 2) * 0.08 for i in range(4)],
                values,
                color=colour,
                marker=marker,
                s=28,
                label=f"R{repetition}",
            )
            paired_series.append(dict(name=f"R{repetition}", values=values))

        axes[1].axhline(1, color="#787878", linestyle=":", linewidth=1)
        axes[1].set(
            xticks=range(4),
            xticklabels=("2,048", "4,096", "8,192", "12,288"),
            ylabel="Width-one / width-two time",
            xlabel="Source tokens per chunk",
            title="(b) Paired batching speedup",
            ylim=(0.7, 1.35),
        )
        axes[1].legend(fontsize=8, frameon=False)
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
