"""Compute-placement figures and exact run references for the paper and slides."""

import csv
import json
from pathlib import Path

from spark_llm_summarization.artifacts import file_sha256
from .style import BRAND_COLORS, REPETITION_COLORS, save_plot


POLICIES = (
    ("equal_count", "A: equal count", "blue", "o"),
    ("token_balanced", "B: token balanced", "orange", "^"),
    ("estimated_compute", "C: estimated compute", "green", "D"),
)


def compute_saving_series(comparisons: list[dict]) -> list[dict]:
    """Keep C's baseline and repetition matches explicit in both publication views."""
    selected = [
        comparison
        for comparison in comparisons
        if comparison["candidate"] == "estimated-compute"
    ]
    if (
        len(selected) != 2
        or {comparison["baseline"] for comparison in selected}
        != {"equal-count", "token-balanced"}
        or any(
            len(comparison["pairs"]) != 3
            or {pair["repetition"] for pair in comparison["pairs"]} != {1, 2, 3}
            for comparison in selected
        )
    ):
        raise ValueError(
            "Compute savings require both baselines in all three repetitions"
        )

    pairs = {
        comparison["baseline"]: {
            pair["repetition"]: pair for pair in comparison["pairs"]
        }
        for comparison in selected
    }
    series = []
    for repetition in (1, 2, 3):
        values = [
            pairs[baseline][repetition]["percent_time_saved"] / 100
            for baseline in ("equal-count", "token-balanced")
        ]
        series.append(dict(name=f"R{repetition}", values=values))

    return series


class ComputeAssets:
    """Publish the separate nine-run cohort without changing earlier comparisons."""

    def __init__(self, root: Path, output: Path):
        self.root = root
        self.report = output
        self.data = output / "data"
        self.source = root / "evidence/estimated-compute/analysis.json"

    def load(self) -> dict:
        """Reject changed analysis records or incomplete output-preservation evidence."""
        provenance = json.loads(
            (self.source.parent / "analysis-provenance.json").read_text()
        )
        analysis = json.loads(self.source.read_text())
        if (
            file_sha256(self.source) != provenance["output_files"]["analysis.json"]
            or analysis["accepted_runs"] != 9
            or analysis["required_output_pairs"] != 9
            or analysis["output_preservation"] != "pass"
        ):
            raise ValueError(
                "Compute-placement publication evidence is changed or incomplete"
            )

        return analysis

    def update_register(self, analysis: dict) -> None:
        """Append the new cohort and link its finding to the original raw members."""
        path = self.data / "run_register.csv"
        with path.open() as stream:
            reader = csv.DictReader(stream)
            fields, rows = reader.fieldnames, list(reader)

        references = []
        for run in analysis["observations"]:
            prefix = f"results/attempts/{run['run_id']}/attempt-0001/result"
            record = {key: run.get(key, "") for key in fields}
            record.update(
                campaign="estimated-compute",
                source_archive="evidence/estimated-compute/campaign.tar.gz",
                timing_member=f"{prefix}/timing.json",
                config_member=f"{prefix}/resolved-config.json",
            )
            rows.append(record)
            references.append(
                dict(campaign_id=run["campaign_id"], run_id=run["run_id"])
            )

        if (
            len(rows) != 129
            or len({(r["campaign_id"], r["run_id"]) for r in rows}) != 129
        ):
            raise ValueError(
                "The combined publication register needs 129 distinct runs"
            )

        with path.open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)

        path = self.data / "claim_sources.json"
        claims = json.loads(path.read_text())
        claims["E15"] = references
        path.write_text(json.dumps(claims, indent=2) + "\n")

    def render(self) -> None:
        import matplotlib.pyplot as plt

        analysis = self.load()
        groups = {
            policy: sorted(
                (run for run in analysis["observations"] if run["policy"] == policy),
                key=lambda run: run["repetition"],
            )
            for policy, _, _, _ in POLICIES
        }
        references = [
            dict(campaign_id=run["campaign_id"], run_id=run["run_id"])
            for run in analysis["observations"]
        ]
        charts = {}
        figure, axes = plt.subplots(1, 2, figsize=(7.5, 3.75), layout="constrained")
        panels = (
            ("C23", "complete_job_seconds", "Complete-job time (s)", "Job time"),
            (
                "C24",
                "final_worker_only_seconds",
                "Final-worker-only interval (s)",
                "Completion tail",
            ),
        )
        for identifier, field, units, title in panels:
            series = []
            for policy, label, colour, marker in POLICIES:
                values = [run[field] for run in groups[policy]]
                series.append(dict(name=label[0], policy=policy, values=values))
            charts[identifier] = dict(
                title=title,
                categories=["R1", "R2", "R3"],
                series=series,
                source_runs=references,
                original_source="evidence/estimated-compute/analysis.json",
                units="seconds",
                formula=field,
            )

        series = compute_saving_series(analysis["comparisons"])
        for index, (colour, marker) in enumerate(
            zip(REPETITION_COLORS, ("o", "s", "^"))
        ):
            values = [100 * value for value in series[index]["values"]]
            axes[0].scatter(
                [position + (index - 1) * 0.08 for position in range(2)],
                values,
                color=colour,
                marker=marker,
                label=f"R{index + 1}",
                s=30,
            )

        axes[0].axhline(0, color="#787878", linestyle=":", linewidth=1)
        axes[0].set(
            title="(a) Paired time saved by C",
            xticks=(0, 1),
            xticklabels=("Relative to A", "Relative to B"),
            ylabel="Complete-job time saved (%)",
            ylim=(-3, 9),
        )
        axes[0].legend(
            frameon=False,
            fontsize=8.5,
            ncol=3,
            loc="upper center",
            bbox_to_anchor=(0.5, -0.18),
        )
        charts["C25"] = dict(
            title="Paired complete-job time saved by C",
            categories=["Relative to A", "Relative to B"],
            series=series,
            source_runs=references,
            original_source="evidence/estimated-compute/analysis.json",
            units="fraction",
            formula="1 - T_C / T_baseline within repetition",
        )
        for policy, label, colour, marker in POLICIES:
            axes[1].scatter(
                (1, 2, 3),
                [run["final_worker_only_seconds"] for run in groups[policy]],
                color=BRAND_COLORS[colour],
                marker=marker,
                label=label,
                s=30,
            )
        axes[1].set(
            title="(b) Native completion tail",
            xlabel="Repetition",
            ylabel="Final-worker-only interval (s)",
            xticks=(1, 2, 3),
        )
        axes[1].set_ylim(0, 75)
        axes[1].legend(
            frameon=False,
            fontsize=8.5,
            loc="upper center",
            bbox_to_anchor=(0.5, -0.18),
        )
        save_plot(figure, self.report, "estimated-compute")

        table = [["Policy", "R1 (s)", "R2 (s)", "R3 (s)", "Task max/median"]]
        for policy, label, _, _ in POLICIES:
            runs = groups[policy]
            ratios = [run["task_max_to_median"] for run in runs]
            table.append(
                [
                    label[0],
                    *[f"{run['complete_job_seconds']:.2f}" for run in runs],
                    f"{min(ratios):.3f}--{max(ratios):.3f}",
                ]
            )

        lines = [
            "\\begin{tabular}{lrrrr}",
            "\\toprule",
            " & ".join(table[0]) + r" \\",
            "\\midrule",
        ]
        lines.extend(" & ".join(row) + r" \\" for row in table[1:])
        lines.extend(["\\bottomrule", "\\end{tabular}"])
        (self.report / "tables/estimated-compute.tex").write_text(
            "\n".join(lines) + "\n"
        )
        payload = dict(
            source="evidence/estimated-compute/analysis.json",
            source_sha256=file_sha256(self.source),
            charts=charts,
            table=table,
            comparisons=analysis["comparisons"],
        )
        (self.data / "estimated_compute_data.json").write_text(
            json.dumps(payload, indent=2) + "\n"
        )
        self.update_register(analysis)
