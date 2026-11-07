"""Publication summaries for the larger natural-workload placement study."""

from collections import defaultdict
import json
from pathlib import Path
from statistics import median

from ..artifacts import file_sha256
from .af_evidence import CAMPAIGN_ID, DIRECTORY, DRAWS, PARTITIONS, POLICIES, checked_af
from .style import POLICY_COLORS, POLICY_REPETITION_COLORS, REPETITION_COLORS, save_plot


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


class AFAssets:
    """Generate AF figures and tables from the compact audited checkpoint."""

    def __init__(self, root: Path, output: Path):
        self.root, self.output = root, output

    def render(self) -> None:
        import matplotlib.pyplot as plt
        from .study import StudyAssets

        data = summarize_af(self.root)
        charts = af_chart_data(data)

        def points(axis, chart, policy_colors=False):
            for index, series in enumerate(chart["series"]):
                color = (
                    POLICY_REPETITION_COLORS[series["policy"]][index % 3]
                    if policy_colors
                    else REPETITION_COLORS[index % 3]
                )
                marker = (
                    ("o" if series["policy"] == POLICIES[0] else "^")
                    if policy_colors
                    else ("o", "s", "^")[index % 3]
                )
                axis.scatter(
                    series["xValues"],
                    series["values"],
                    color=color,
                    marker=marker,
                    s=24,
                    label=series["name"],
                    alpha=1,
                )
            axis.set_xticks(range(len(chart["categories"])), chart["categories"])
            axis.set_ylabel(chart["units"].capitalize())
            axis.grid(axis="y", alpha=0.18)
            axis.set_axisbelow(True)

        figure, axis = plt.subplots(figsize=(8, 3.1), layout="constrained")
        points(axis, charts["F01"])
        for index in range(9):
            values = [series["values"][index] for series in charts["F01"]["series"]]
            axis.plot(
                [index - 0.18, index + 0.18],
                [median(values)] * 2,
                color="#202020",
                linewidth=1.6,
            )
        axis.axhline(0, color="#666666", linewidth=0.8)
        axis.set_ylim(-1.15, 2.35)
        axis.set_ylabel("Complete-job time saved by B (%)")
        figure.legend(
            *axis.get_legend_handles_labels(),
            loc="outside upper center",
            ncol=3,
            frameon=False,
        )
        save_plot(figure, self.output, "af-placement")

        figure, axes = plt.subplots(
            1, 3, figsize=(8, 3), sharey=True, layout="constrained"
        )
        for index, axis in enumerate(axes):
            chart = charts[f"F0{index + 2}"]
            points(axis, chart, True)
            for policy in POLICIES:
                series = [row for row in chart["series"] if row["policy"] == policy]
                axis.plot(
                    range(3),
                    [median(row["values"][i] for row in series) for i in range(3)],
                    color=POLICY_COLORS[policy],
                    linewidth=1.5,
                )
            axis.set(
                title=DRAWS[index].upper(), xlabel="Spark partitions K", ylim=(250, 265)
            )
            if index:
                axis.set_ylabel("")
        axes[0].set_ylabel("Reports per allocated GPU-hour")
        figure.legend(
            *axes[0].get_legend_handles_labels(),
            loc="outside upper center",
            ncol=6,
            frameon=False,
            fontsize=8,
        )
        save_plot(figure, self.output, "af-throughput")

        figure, axes = plt.subplots(2, 1, figsize=(8, 5.5), layout="constrained")
        for axis, identifier in zip(axes, ("F05", "F06")):
            points(axis, charts[identifier])
            axis.tick_params(axis="x", labelsize=8)
        axes[0].set_ylim(155, 205)
        axes[0].set_ylabel("Changed summaries / 1,000")
        axes[1].axhline(0, color="#666666", linewidth=0.8)
        axes[1].set_ylabel("Paired mean ROUGE-L change")
        figure.legend(
            *axes[0].get_legend_handles_labels(),
            loc="outside upper center",
            ncol=3,
            frameon=False,
        )
        save_plot(figure, self.output, "af-quality")

        figure, axis = plt.subplots(figsize=(8, 3.1), layout="constrained")
        points(axis, charts["F07"], True)
        axis.set_ylim(0, 175)
        axis.set_ylabel("Native final-worker-only interval (s)")
        figure.legend(
            *axis.get_legend_handles_labels(),
            loc="outside upper center",
            ncol=6,
            frameon=False,
            fontsize=8,
        )
        save_plot(figure, self.output, "af-tails")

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
