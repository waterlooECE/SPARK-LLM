"""Workload figures and data for the paper and presentation."""

import csv
import hashlib
import json
from pathlib import Path

from statistics import median

from .style import REPETITION_COLORS, save_plot


class WorkloadAssets:
    """Generate workload publication assets from retained local evidence."""

    def __init__(self, root: Path, output: Path):
        self.root = root
        self.report = output
        self.data = output / "data"
        self.source = root / "evidence/workload-scaling/analysis.json"

    def write_table(self, name, columns, rows):
        """Write a booktabs fragment, leaving captions and labels in the report."""
        body = ["\\begin{tabular}{" + columns + "}", "\\toprule"]
        body.extend((" & ".join(row) + " \\\\" for row in rows[:1]))
        body.append("\\midrule")
        body.extend((" & ".join(row) + " \\\\" for row in rows[1:]))
        body.extend(["\\bottomrule", "\\end{tabular}"])
        (self.report / "tables" / (name + ".tex")).write_text("\n".join(body) + "\n")

    def update_register(self, analysis):
        """Add the separate cohort without duplicating any earlier observations."""
        target = self.data / "run_register.csv"

        with target.open() as stream:
            reader = csv.DictReader(stream)
            fields = reader.fieldnames
            previous = list(reader)

        if "document_count" not in fields:
            fields.append("document_count")

        for row in previous:
            row.setdefault("document_count", "48")

        campaign = analysis["campaign_id"]
        rows = [row for row in previous if row["campaign_id"] != campaign]

        with (
            self.root / "evidence/workload-scaling/run-register.csv"
        ).open() as stream:
            new_register = {row["run_id"]: row for row in csv.DictReader(stream)}

        for observation in analysis["observations"]:
            row = {key: observation.get(key, "") for key in fields}
            row.update(new_register[observation["run_id"]])
            row.update(
                campaign="workload-scaling", profile="size-family", chunk_width=1
            )
            rows.append({key: row[key] for key in fields})

        assert (
            len(rows)
            == len({(row["campaign_id"], row["run_id"]) for row in rows})
            == 120
        )

        with target.open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)

        claims_path = self.data / "claim_sources.json"
        claims = json.loads(claims_path.read_text())

        for identifier, included in (
            (
                "E12",
                [
                    row
                    for row in rows
                    if row["campaign_id"] == campaign and int(row["gpu_workers"]) == 3
                ],
            ),
            (
                "E13",
                [
                    row
                    for row in rows
                    if row["campaign_id"] == campaign
                    and int(row["document_count"]) == 16 * int(row["gpu_workers"])
                ],
            ),
        ):
            claims[identifier] = included

        claims_path.write_text(json.dumps(claims, indent=2) + "\n")

    def render(self):
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        from matplotlib.ticker import PercentFormatter

        analysis = json.loads(self.source.read_text())

        assert analysis["accepted_runs"] == 30

        assert analysis["required_output_pairs"] == 15

        assert analysis["output_preservation"] == "pass"

        pairs, weak = (analysis["size_pairs"], analysis["weak_scaling"])

        assert len(pairs) == 9 and len(weak) == 18

        campaign = analysis["campaign_id"]

        def references(run_ids):
            return [
                dict(campaign_id=campaign, run_id=run_id)
                for run_id in sorted(set(run_ids))
            ]

        source = "evidence/workload-scaling/analysis.json"
        size_series = [
            dict(
                name=f"R{repetition}",
                values=[
                    next(
                        (
                            row["percent_saved"] / 100
                            for row in pairs
                            if row["document_count"] == count
                            and row["repetition"] == repetition
                        )
                    )
                    for count in (16, 32, 48)
                ],
            )
            for repetition in (1, 2, 3)
        ]
        weak_series = []

        for policy, label in (("equal_count", "A"), ("token_balanced", "B")):
            for repetition in (1, 2, 3):
                weak_series.append(
                    dict(
                        name=f"{label} R{repetition}",
                        policy=policy,
                        kind="repetition",
                        values=[
                            next(
                                (
                                    row["weak_time_efficiency"]
                                    for row in weak
                                    if row["policy"] == policy
                                    and row["repetition"] == repetition
                                    and (row["gpu_workers"] == workers)
                                )
                            )
                            for workers in (1, 2, 3)
                        ],
                    )
                )

            weak_series.append(
                dict(
                    name=f"{label} median",
                    policy=policy,
                    kind="median",
                    values=[
                        median(
                            (
                                row["weak_time_efficiency"]
                                for row in weak
                                if row["policy"] == policy
                                and row["gpu_workers"] == workers
                            )
                        )
                        for workers in (1, 2, 3)
                    ],
                )
            )

        charts = {
            "S01": dict(
                title="Placement effect by workload size",
                units="fraction",
                categories=["16", "32", "48"],
                series=size_series
                + [dict(name="No saving", kind="reference", values=[0, 0, 0])],
                source_runs=references(
                    [
                        run
                        for row in pairs
                        for run in (row["equal_count_run"], row["token_balanced_run"])
                    ]
                ),
                original_source=source,
                formula="100*(T_A-T_B)/T_A; plotted as a fraction; same-repetition pairs at p=3,K=12,width=1",
            ),
            "S02": dict(
                title="Reduced weak-scaling time efficiency",
                units="fraction",
                categories=["1 / 16", "2 / 32", "3 / 48"],
                series=weak_series
                + [dict(name="Ideal reference", kind="reference", values=[1, 1, 1])],
                source_runs=references([row["run_id"] for row in weak]),
                original_source=source,
                formula="T(16 reports,1 GPU)/T(16*p reports,p GPUs), within policy and repetition; K=4*p,width=1",
            ),
        }
        (self.data / "workload_scaling_data.json").write_text(
            json.dumps(
                dict(
                    source=source,
                    source_sha256=hashlib.sha256(self.source.read_bytes()).hexdigest(),
                    charts=charts,
                ),
                indent=2,
            )
            + "\n"
        )
        plt.rcParams.update(
            {
                "font.family": "DejaVu Sans",
                "font.size": 10,
                "axes.labelsize": 10,
                "axes.titlesize": 11,
                "svg.fonttype": "none",
                "pdf.fonttype": 42,
            }
        )
        fig, axes = plt.subplots(1, 3, figsize=(9.5, 3.2), layout="constrained")
        markers = ("o", "s", "^")

        for index, series in enumerate(size_series):
            axes[0].scatter(
                [position + (index - 1) * 0.09 for position in range(3)],
                series["values"],
                color=REPETITION_COLORS[index],
                marker=markers[index],
                s=35,
                label=series["name"],
                zorder=3,
            )

        axes[0].axhline(0, color="#777777", linewidth=1, linestyle=":")
        axes[0].set(
            xticks=range(3),
            xticklabels=["16", "32", "48"],
            xlabel="Reports (3 GPUs, K=12)",
            ylabel="Complete-job time saved by B",
            title="(a) Workload size",
            ylim=(-0.05, 0.16),
        )
        axes[0].legend(frameon=False, ncol=3, fontsize=8, loc="upper right")

        for axis, policy, label in zip(
            axes[1:], ("equal_count", "token_balanced"), ("A", "B")
        ):
            selected = [series for series in weak_series if series["policy"] == policy]

            for index, series in enumerate(selected):
                if series["kind"] == "median":
                    axis.plot(
                        range(3),
                        series["values"],
                        color="#111111",
                        marker="D",
                        markersize=4,
                        linewidth=1.4,
                        label="Median",
                        zorder=3,
                    )
                else:
                    axis.scatter(
                        [position + (index - 1) * 0.07 for position in range(3)],
                        series["values"],
                        color=REPETITION_COLORS[index],
                        marker=markers[index],
                        s=24,
                        zorder=4,
                    )

            axis.axhline(1, color="#777777", linewidth=1, linestyle=":")
            axis.set(
                xticks=range(3),
                xticklabels=["1 / 16", "2 / 32", "3 / 48"],
                xlabel="GPUs / reports (K=4p)",
                ylabel="Weak time efficiency",
                title=f"({'b' if label == 'A' else 'c'}) Weak scaling: {label}",
                ylim=(0.94, 1.015),
            )
            axis.legend(frameon=False, fontsize=8, loc="lower left")

        for axis in axes:
            axis.yaxis.set_major_formatter(PercentFormatter(1, decimals=0))
            axis.grid(axis="y", color="#e0e4e7", linewidth=0.6)
            axis.spines[["top", "right"]].set_visible(False)

        save_plot(fig, self.report, "workload-scaling")
        family = [["Reports", "Source tokens", "Length CV", "Chunk calls", "Merges"]]
        effects = [["Reports", "R1 (\\%)", "R2 (\\%)", "R3 (\\%)", "Median (s)"]]

        for count in (16, 32, 48):
            workload = analysis["workloads"][str(count)]
            family.append(
                [
                    str(count),
                    f"{workload['statistics']['total_source_tokens']:,}",
                    f"{workload['statistics']['length_cv']:.3f}",
                    str(workload["chunk_calls"]),
                    str(workload["merge_calls"]),
                ]
            )
            selected = [row for row in pairs if row["document_count"] == count]
            effects.append(
                [
                    str(count),
                    *[f"{row['percent_saved']:+.2f}" for row in selected],
                    f"{median((row['seconds_saved'] for row in selected)):+.2f}",
                ]
            )

        self.write_table("size-workloads", "rrrrr", family)
        self.write_table("size-effects", "rrrrr", effects)
        self.update_register(analysis)
        print(
            "Wrote workload-scaling figure, two tables, shared native-chart data and a 120-run register"
        )
