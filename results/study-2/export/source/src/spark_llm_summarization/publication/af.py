"""Publication summaries for the larger natural-workload placement study."""

from collections import defaultdict
import json
from pathlib import Path
from statistics import median

from ..artifacts import file_sha256
from .af_evidence import CAMPAIGN_ID, DIRECTORY, DRAWS, PARTITIONS, POLICIES, checked_af
from .style import (
    BRAND_COLORS,
    POLICY_COLORS,
    REPETITION_COLORS,
    plot_observed_range,
    save_plot,
)


def summarize_af(root: Path) -> dict:
    """Calculate paired effects and observed ranges without pooling repetitions."""
    data = checked_af(root)
    runs = data["observations"]
    groups = defaultdict(list)
    for run in runs:
        groups[run["condition_id"]].append(run)

    conditions = []
    for condition_id, group in sorted(groups.items()):
        times = [run["complete_job_seconds"] for run in group]
        conditions.append(
            dict(
                condition_id=condition_id,
                draw=group[0]["draw"],
                policy=group[0]["policy"],
                partitions=group[0]["partitions"],
                median_seconds=median(times),
                minimum_seconds=min(times),
                maximum_seconds=max(times),
                range_percent=100 * (max(times) - min(times)) / median(times),
                median_reports_per_gpu_hour=median(
                    3600000 / (3 * time) for time in times
                ),
                median_source_tokens_per_second=median(
                    group[0]["source_tokens"] / time for time in times
                ),
            )
        )

    indexed = {
        (r["draw"], r["policy"], r["partitions"], r["repetition"]): r for r in runs
    }
    pairs = []
    for draw in DRAWS:
        for partitions in PARTITIONS:
            for repetition in (1, 2, 3):
                before, after = [
                    indexed[draw, policy, partitions, repetition] for policy in POLICIES
                ]
                pairs.append(
                    dict(
                        draw=draw,
                        partitions=partitions,
                        repetition=repetition,
                        equal_count_run=before["run_id"],
                        token_balanced_run=after["run_id"],
                        percent_time_saved=100
                        * (
                            before["complete_job_seconds"]
                            - after["complete_job_seconds"]
                        )
                        / before["complete_job_seconds"],
                    )
                )

    quality = data["quality"]
    by_id = {run["run_id"]: run for run in runs}
    comparisons = []
    for pair in quality["comparisons"]:
        before, after = [by_id[pair[key]] for key in ("baseline_run", "candidate_run")]
        family = (
            "A → B"
            if before["policy"] != after["policy"]
            else (
                f"{'A' if before['policy'] == POLICIES[0] else 'B'}: K{before['partitions']} → K{after['partitions']}"
            )
        )
        comparisons.append(
            dict(
                baseline_run=pair["baseline_run"],
                candidate_run=pair["candidate_run"],
                draw=before["draw"],
                family=family,
                repetition=pair["repetition"],
                changed_documents=pair["changed_documents"],
                rouge_l_f1_difference=pair["f1_differences"]["rougeL"]["mean"],
            )
        )

    return dict(
        campaign_id=CAMPAIGN_ID,
        observations=runs,
        conditions=conditions,
        policy_pairs=pairs,
        quality_comparisons=comparisons,
        acceptance=quality["acceptance"],
        formulas=dict(
            percent_time_saved="100 * (T_A - T_B) / T_A, within repetition",
            reports_per_gpu_hour="3600 * 1000 / (3 * complete_job_seconds)",
            source_tokens_per_second="manifest source tokens / complete_job_seconds",
            range_percent="100 * (max(T) - min(T)) / median(T), within condition",
        ),
    )


def af_chart_data(data: dict) -> dict:
    """Build native-chart coordinates shared by the paper and presentation."""
    runs = data["observations"]
    categories = [f"{draw.upper()}\nK={k}" for draw in DRAWS for k in PARTITIONS]
    charts = {}

    def add(identifier, title, categories, series, included, formula, units):
        charts[identifier] = dict(
            title=title,
            categories=categories,
            series=series,
            source_runs=[
                dict(campaign_id=CAMPAIGN_ID, run_id=run["run_id"]) for run in included
            ],
            formula=formula,
            units=units,
            evidence_status="execution complete; output preservation inconclusive",
        )

    series = []
    for repetition in (1, 2, 3):
        values = [
            pair["percent_time_saved"]
            for pair in data["policy_pairs"]
            if pair["repetition"] == repetition
        ]
        series.append(
            dict(
                name=f"R{repetition}",
                values=values,
                xValues=[i + (repetition - 2) * 0.12 for i in range(9)],
            )
        )
    add(
        "F01",
        "AF paired placement effects",
        categories,
        series,
        runs,
        data["formulas"]["percent_time_saved"],
        "percent",
    )

    for draw_index, draw in enumerate(DRAWS):
        selected = [run for run in runs if run["draw"] == draw]
        series = []
        for policy in POLICIES:
            for repetition in (1, 2, 3):
                group = sorted(
                    (
                        r
                        for r in selected
                        if r["policy"] == policy and r["repetition"] == repetition
                    ),
                    key=lambda r: r["partitions"],
                )
                series.append(
                    dict(
                        name=f"{'A' if policy == POLICIES[0] else 'B'} R{repetition}",
                        policy=policy,
                        values=[
                            3600000 / (3 * r["complete_job_seconds"]) for r in group
                        ],
                        xValues=[
                            i
                            + (repetition - 2) * 0.07
                            + (-0.12 if policy == POLICIES[0] else 0.12)
                            for i in range(3)
                        ],
                    )
                )
        add(
            f"F0{draw_index + 2}",
            f"{draw.upper()} useful throughput",
            ["3", "12", "48"],
            series,
            selected,
            data["formulas"]["reports_per_gpu_hour"],
            "reports per allocated GPU-hour",
        )

    families = list(
        dict.fromkeys(pair["family"] for pair in data["quality_comparisons"])
    )
    families.sort(key=lambda family: (family != "A → B", family))
    for identifier, field, title, units in (
        ("F05", "changed_documents", "Changed final summaries", "documents per 1000"),
        ("F06", "rouge_l_f1_difference", "Paired mean ROUGE-L change", "F1 difference"),
    ):
        series = []
        for draw in DRAWS:
            selected = [
                pair for pair in data["quality_comparisons"] if pair["draw"] == draw
            ]
            series.append(
                dict(
                    name=draw.upper(),
                    values=[pair[field] for pair in selected],
                    xValues=[
                        families.index(pair["family"])
                        + (DRAWS.index(draw) - 1) * 0.16
                        + (pair["repetition"] - 2) * 0.025
                        for pair in selected
                    ],
                )
            )
        add(
            identifier,
            title,
            families,
            series,
            runs,
            "Candidate minus baseline, paired on the same 1000 documents",
            units,
        )

    series = []
    for policy in POLICIES:
        for repetition in (1, 2, 3):
            group = sorted(
                (
                    run
                    for run in runs
                    if run["policy"] == policy and run["repetition"] == repetition
                ),
                key=lambda run: (run["draw"], run["partitions"]),
            )
            series.append(
                dict(
                    name=f"{'A' if policy == POLICIES[0] else 'B'} R{repetition}",
                    policy=policy,
                    values=[run["final_worker_only_seconds"] for run in group],
                    xValues=[
                        i
                        + (repetition - 2) * 0.07
                        + (-0.12 if policy == POLICIES[0] else 0.12)
                        for i in range(9)
                    ],
                )
            )
    add(
        "F07",
        "AF native completion tails",
        categories,
        series,
        runs,
        "Latest native task finish minus second-latest worker finish",
        "seconds",
    )
    return charts


def distinct_quality_contrasts(data):
    """Collapse repeated equal metrics within each draw and named contrast."""
    runs = {row["run_id"]: row for row in data["observations"]}
    grouped = defaultdict(list)
    for row in data["quality_comparisons"]:
        family = row["family"]
        if family == "A → B":
            family += f" at K={runs[row['baseline_run']]['partitions']}"
        grouped[family, row["draw"]].append(row)

    contrasts = [
        *(f"A → B at K={partitions}" for partitions in PARTITIONS),
        *(f"{policy}: K3 → K{partitions}" for policy in ("A", "B")
          for partitions in PARTITIONS[1:]),
    ]
    results = {}
    for contrast in contrasts:
        for draw in DRAWS:
            rows = grouped[contrast, draw]
            metrics = ("changed_documents", "rouge_l_f1_difference")
            if (
                sorted(row["repetition"] for row in rows) != [1, 2, 3]
                or any(len({row[field] for row in rows}) != 1 for field in metrics)
            ):
                raise ValueError(f"AF quality metrics differ by run: {contrast}/{draw}")

            results[contrast, draw] = rows[0]

    return contrasts, results


class AFAssets:
    """Generate AF figures and tables from the compact audited checkpoint."""

    def __init__(self, root: Path, output: Path):
        self.root, self.output = root, output

    def render(self) -> None:
        import matplotlib.pyplot as plt
        from .study import StudyAssets

        data = summarize_af(self.root)
        charts = af_chart_data(data)

        figure, axes = plt.subplots(
            1, 3, figsize=(8, 3.1), sharey=True, layout="constrained"
        )
        for panel, (draw, axis) in enumerate(zip(DRAWS, axes, strict=True)):
            window = slice(panel * 3, panel * 3 + 3)
            repetitions = [row["values"][window] for row in charts["F01"]["series"]]
            plot_observed_range(
                axis, range(3), repetitions, color=BRAND_COLORS["teal"],
                label="Paired median and observed min–max",
            )

            for index, values in enumerate(repetitions):
                axis.scatter(
                    [position + (index - 1) * 0.08 for position in range(3)],
                    values, marker=("o", "s", "^")[index], s=16,
                    color=REPETITION_COLORS[index], alpha=0.8, label=f"R{index + 1}",
                )
            axis.axhline(0, color=BRAND_COLORS["gray"], linestyle=":", linewidth=1)
            axis.set(title=draw.upper(), xticks=range(3), xticklabels=PARTITIONS,
                     xlabel="Spark partitions K", ylim=(-1.15, 2.35))
            axis.grid(axis="y", alpha=0.18)

        axes[0].set_ylabel("Job time saved by B (%)")
        figure.legend(*axes[0].get_legend_handles_labels(), loc="outside upper center",
                      ncol=4, frameon=False, fontsize=8)
        save_plot(figure, self.output, "af-placement")

        for stem, ylabel, limits, show_runs in (
            ("af-throughput", "Reports per allocated GPU-hour",
             (250, 265), False),
            ("af-tails", "Final-worker-only interval (s)", (0, 175), True),
        ):
            figure, axes = plt.subplots(
                1, 3, figsize=(8, 3.1), sharey=True, layout="constrained"
            )
            for panel, (draw, axis) in enumerate(zip(DRAWS, axes, strict=True)):
                chart = charts["F07"] if show_runs else charts[f"F0{panel + 2}"]
                window = slice(panel * 3, panel * 3 + 3) if show_runs else slice(None)
                for policy, label, offset, marker, line in (
                    (POLICIES[0], "Policy A", -0.09, "o", "--"),
                    (POLICIES[1], "Policy B", 0.09, "^", "-"),
                ):
                    repetitions = [
                        row["values"][window] for row in chart["series"]
                        if row["policy"] == policy
                    ]
                    positions = [index + offset for index in range(3)]
                    color = POLICY_COLORS[policy]
                    plot_observed_range(
                        axis, positions, repetitions, color=color, marker=marker,
                        line="none" if show_runs else line, label=label,
                    )

                    if show_runs:
                        for index, values in enumerate(repetitions):
                            axis.scatter(
                                [position + (index - 1) * 0.035 for position in positions],
                                values, color=color, marker=marker, alpha=0.55, s=13,
                            )

                axis.set(title=draw.upper(), xlabel="Spark partitions K", ylim=limits,
                         xticks=range(3), xticklabels=PARTITIONS)
                axis.grid(axis="y", alpha=0.18)

            axes[0].set_ylabel(ylabel)
            figure.legend(*axes[0].get_legend_handles_labels(),
                          loc="outside upper center", ncol=2, frameon=False, fontsize=8)
            save_plot(figure, self.output, stem)

        contrasts, results = distinct_quality_contrasts(data)
        figure, axes = plt.subplots(
            1, 2, figsize=(8.4, 3.7), sharey=True, layout="constrained"
        )
        for axis, field, unit, scale in (
            (axes[0], "changed_documents", "Changed summaries per 1,000", 1),
            (axes[1], "rouge_l_f1_difference", "Mean ROUGE-L F1 change (×10⁻⁴)", 10000),
        ):
            for index, contrast in enumerate(contrasts):
                values = [results[contrast, draw][field] * scale for draw in DRAWS]
                axis.hlines(index, min(values), max(values), color="#9caab3",
                            label="Range across draws" if index == 0 else None)
                for draw_index, (draw, value) in enumerate(zip(DRAWS, values, strict=True)):
                    axis.scatter(
                        value, index + (draw_index - 1) * 0.11,
                        color=REPETITION_COLORS[draw_index],
                        marker=("o", "s", "^")[draw_index], s=21,
                        label=draw.upper() if index == 0 else None,
                    )
            axis.set_xlabel(unit)
            axis.grid(axis="x", alpha=0.18)

        axes[0].set(yticks=range(len(contrasts)), yticklabels=contrasts,
                    ylim=(len(contrasts) - 0.55, -0.55))
        axes[1].axvline(0, color=BRAND_COLORS["gray"], linestyle=":", linewidth=1)
        figure.legend(*axes[0].get_legend_handles_labels(), loc="outside upper center",
                      ncol=4, frameon=False, fontsize=8)
        save_plot(figure, self.output, "af-quality")

        helpers = StudyAssets(self.root, self.output)
        rows = []
        for draw in DRAWS:
            for k in PARTITIONS:
                conditions = [
                    next(
                        row
                        for row in data["conditions"]
                        if row["draw"] == draw
                        and row["partitions"] == k
                        and row["policy"] == policy
                    )
                    for policy in POLICIES
                ]
                paired = [
                    row["percent_time_saved"]
                    for row in data["policy_pairs"]
                    if row["draw"] == draw and row["partitions"] == k
                ]
                rows.append(
                    [
                        draw.upper(),
                        k,
                        *[f"{row['median_seconds']:.2f}" for row in conditions],
                        helpers.interval(paired, 2),
                        *[
                            f"{row['median_reports_per_gpu_hour']:.2f}"
                            for row in conditions
                        ],
                    ]
                )
        helpers.table(
            "af-results",
            "llrrrrr",
            [
                "Draw",
                "$K$",
                "$T_A$ (s)",
                "$T_B$ (s)",
                "B savings (\\%)",
                "$G_A$",
                "$G_B$",
            ],
            rows,
        )
        data["charts"] = charts
        manifest = json.loads((self.root / DIRECTORY / "manifest.json").read_text())
        data["source_sha256"] = {
            f"{DIRECTORY}/{name}": digest
            for name, digest in manifest["retained_files"].items()
        }
        data["source_sha256"][f"{DIRECTORY}/manifest.json"] = file_sha256(
            self.root / DIRECTORY / "manifest.json"
        )
        (self.output / "data/af_data.json").write_text(
            json.dumps(data, indent=2) + "\n"
        )
