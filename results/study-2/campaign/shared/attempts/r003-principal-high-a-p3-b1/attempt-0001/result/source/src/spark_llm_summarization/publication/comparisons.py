"""Comparisons figures and data for the paper and presentation."""

from collections import defaultdict
import hashlib
import json
from pathlib import Path
from statistics import median

from .inputs import PublicationInputs
from .style import (
    BATCH_COLORS,
    REPETITION_COLORS,
    POLICY_COLORS,
    WORKLOAD_COLORS,
    save_plot,
)

POLICIES = ("equal_count", "token_balanced")
PROFILES = ("low", "high", "natural")
COLORS = tuple(POLICY_COLORS.values())
MARKERS = ("o", "s", "^")


class ComparisonAssets:
    """Generate comparisons publication assets from retained local evidence."""

    def __init__(self, root: Path, output: Path):
        self.root = root
        self.report = output
        self.data = output / "data"

    def save(self, figure, name):
        save_plot(figure, self.report, name)

    def ecdf(self, values):
        """Return exact step coordinates, retaining ties and every observation."""
        ordered = sorted(values)
        x_values, y_values = ([ordered[0]], [0.0])

        for index, value in enumerate(ordered):
            x_values.extend([value, value])
            y_values.extend([index / len(ordered), (index + 1) / len(ordered)])

        return (x_values, y_values)

    def render(self):
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        from matplotlib.lines import Line2D

        source = self.root / "evidence/full-study/study.json"
        study = json.loads(source.read_text())
        rows = study["observations"]

        assert len(rows) == 84

        assert (
            rows
            == json.loads(
                (self.root / "docs/report/data/completed-study.json").read_text()
            )["observations"]
        )

        by_run = {(row["campaign_id"], row["run_id"]): row for row in rows}

        def select(profile, policy, width=1):
            selected = sorted(
                [
                    row
                    for row in rows
                    if row["profile"] == profile
                    and row["policy"] == policy
                    and (row["gpu_workers"] == 3)
                    and (row["partitions"] == 12)
                    and (row["chunk_width"] == width)
                ],
                key=lambda row: row["repetition"],
            )

            assert [row["repetition"] for row in selected] == [1, 2, 3]

            return selected

        charts, provenance = ({}, {})

        def add(identifier, categories, series, included, formula, **extra):
            unique = {(row["campaign_id"], row["run_id"]): row for row in included}
            charts[identifier] = dict(
                categories=categories,
                series=series,
                formula=formula,
                source_runs=[dict(campaign_id=key[0], run_id=key[1]) for key in unique],
                **extra,
            )
            provenance[identifier] = list(unique)

        labels = [
            f"{profile.title()} {letter}"
            for profile in PROFILES
            for letter in ("A", "B")
        ]
        speedups, speed_runs = ([], [])
        histogram, histogram_runs = ([], [])

        for profile in PROFILES:
            for policy in POLICIES:
                scalar, batched = (select(profile, policy), select(profile, policy, 4))
                speedups.append(
                    [
                        one["complete_job_seconds"] / four["complete_job_seconds"]
                        for one, four in zip(scalar, batched, strict=True)
                    ]
                )
                speed_runs.extend(scalar + batched)

                assert (
                    len(
                        {
                            json.dumps(row["chunk_batch_histogram"], sort_keys=True)
                            for row in batched
                        }
                    )
                    == 1
                )

                counts = batched[0]["chunk_batch_histogram"]
                total = sum(counts.values())

                assert total == batched[0]["physical_chunk_batches"]

                assert (
                    sum((int(width) * count for width, count in counts.items()))
                    == batched[0]["chunk_calls"]
                )

                histogram.append(
                    [counts.get(str(width), 0) / total for width in range(1, 5)]
                )
                histogram_runs.extend(batched)

        add(
            "N01",
            labels,
            [
                dict(name=f"R{rep + 1}", values=[cell[rep] for cell in speedups])
                for rep in range(3)
            ],
            speed_runs,
            "T_width1 / T_width4, same workload/policy/repetition",
        )
        add(
            "N03",
            labels,
            [
                dict(
                    name=f"Width {width}",
                    values=[cell[width - 1] for cell in histogram],
                )
                for width in range(1, 5)
            ],
            histogram_runs,
            "Physical batches of width w / all physical chunk batches; identical histograms across repetitions",
            counts=[
                select(profile, policy, 4)[0]["chunk_batch_histogram"]
                for profile in PROFILES
                for policy in POLICIES
            ],
        )
        interactions = []

        for profile in PROFILES:
            a1, b1, a4, b4 = [
                select(profile, policy, width)
                for width, policy in (
                    (1, POLICIES[0]),
                    (1, POLICIES[1]),
                    (4, POLICIES[0]),
                    (4, POLICIES[1]),
                )
            ]
            interactions.append(
                [
                    a4[r]["complete_job_seconds"]
                    - b4[r]["complete_job_seconds"]
                    - (a1[r]["complete_job_seconds"] - b1[r]["complete_job_seconds"])
                    for r in range(3)
                ]
            )

        add(
            "N02",
            [p.title() for p in PROFILES],
            [
                dict(name=f"R{rep + 1}", values=[cell[rep] for cell in interactions])
                for rep in range(3)
            ],
            speed_runs,
            "(T_A4 - T_B4) - (T_A1 - T_B1), same repetition; seconds",
        )

        assert all((value < 0 for value in interactions[1]))

        groups = defaultdict(list)

        for row in rows:
            groups[row["condition_id"]].append(row)

        assert len(groups) == 28

        group_sets = [
            sorted(
                (
                    key
                    for key in groups
                    if groups[key][0]["chunk_width"] == 1
                    and groups[key][0]["partitions"] == 12
                    and (groups[key][0]["profile"] != "natural")
                )
            ),
            sorted(
                (
                    key
                    for key in groups
                    if not (
                        groups[key][0]["chunk_width"] == 1
                        and groups[key][0]["partitions"] == 12
                        and (groups[key][0]["profile"] != "natural")
                    )
                )
            ),
        ]

        for identifier, keys in zip(("N04", "N05"), group_sets, strict=True):
            included, values = ([], [])

            for key in keys:
                current = sorted(groups[key], key=lambda row: row["repetition"])

                assert [row["repetition"] for row in current] == [1, 2, 3]

                center = median((row["complete_job_seconds"] for row in current))
                values.append(
                    [
                        100 * (row["complete_job_seconds"] / center - 1)
                        for row in current
                    ]
                )
                included.extend(current)

            add(
                identifier,
                keys,
                [
                    dict(name=f"R{rep + 1}", values=[cell[rep] for cell in values])
                    for rep in range(3)
                ],
                included,
                "100 * (T / median(T for condition) - 1); all runs retained; percent",
            )

        assert set(provenance["N04"] + provenance["N05"]) == set(by_run)

        lengths, manifest_sources = ({}, {})
        inputs = PublicationInputs(self.root)

        for name in ("principal", "natural"):
            archive_name = f"evidence/full-study/{name}.tar.gz"
            plan = inputs.member(archive_name, "results/plan.json")

            for condition in plan["conditions"]:
                profile = condition["profile"]

                if profile in lengths:
                    continue

                member = "results/" + condition["manifest"]
                manifest = inputs.member(archive_name, member)
                lengths[profile] = [
                    document["source_token_count"]
                    for document in manifest["documents"]
                ]

                assert len(lengths[profile]) == 48

                manifest_sources[profile] = dict(archive=archive_name, member=member)

        length_series = []

        for profile in ("low", "moderate", "high", "natural"):
            xs, ys = self.ecdf([value / 1000 for value in lengths[profile]])
            length_series.append(dict(name=profile.title(), xValues=xs, values=ys))

        add(
            "N06",
            [],
            length_series,
            [],
            "Empirical CDF of 48 frozen source lengths per workload; x in thousand tokens",
            manifests=manifest_sources,
        )

        for index, profile in enumerate(PROFILES, 7):
            series, included, records = ([], [], [])
            quality = study["quality"][
                "natural" if profile == "natural" else "principal"
            ]["comparisons"]

            for policy, letter in zip(POLICIES, ("a", "b"), strict=True):
                scalar, batched = (select(profile, policy), select(profile, policy, 4))

                for condition in (scalar, batched):
                    assert len({row["summary_set_sha256"] for row in condition}) == 1

                pair = next(
                    (
                        pair
                        for pair in quality
                        if pair["baseline_run"] == scalar[0]["run_id"]
                        and pair["candidate_run"] == batched[0]["run_id"]
                    )
                )
                differences = [
                    document["f1_difference"]["rougeL"]
                    for document in pair["per_document"]
                ]

                assert len(differences) == 48

                xs, ys = self.ecdf(differences)
                series.append(
                    dict(
                        name=f"{letter.upper()}: {pair['changed_documents']}/48 changed",
                        xValues=xs,
                        values=ys,
                    )
                )
                included.extend(scalar + batched)
                records.append(
                    dict(
                        baseline_run=pair["baseline_run"],
                        candidate_run=pair["candidate_run"],
                        per_document=pair["per_document"],
                    )
                )

            add(
                f"N{index:02}",
                [],
                series,
                included,
                "Per-document rougeL F1 at width4 minus width1; representative R1 after verifying text identity within each condition",
                comparisons=records,
            )

        plt.rcParams.update(
            {
                "font.family": "DejaVu Sans",
                "font.size": 10.5,
                "axes.titlesize": 11.5,
                "axes.spines.top": False,
                "axes.spines.right": False,
                "pdf.fonttype": 42,
                "svg.fonttype": "none",
                "svg.hashsalt": "spark-llm-comparison",
            }
        )
        fig, axes = plt.subplots(2, 1, figsize=(6.5, 5.4), layout="constrained")

        for axis, cells, names, reference, label in (
            (axes[0], speedups, labels, 1, "Width-one / width-four time"),
            (
                axes[1],
                interactions,
                [p.title() for p in PROFILES],
                0,
                "Change in A-minus-B time (s)",
            ),
        ):
            axis.axhline(reference, color="#777777", ls=":", lw=1)

            for position, values in enumerate(cells):
                for rep, value in enumerate(values):
                    axis.plot(
                        position + (rep - 1) * 0.08,
                        value,
                        marker=MARKERS[rep],
                        color=REPETITION_COLORS[rep],
                        ms=6,
                        ls="none",
                    )

                axis.plot(
                    [position - 0.18, position + 0.18],
                    [median(values)] * 2,
                    color="#111111",
                    lw=1.5,
                )

            axis.set_xticks(range(len(names)), names, fontsize=9.5)
            axis.set_ylabel(label)
            axis.grid(axis="y", alpha=0.2)

        axes[0].set_ylim(0.95, 1.8)
        axes[0].set_title("(a) Paired batching speedup")
        axes[1].set_title("(b) Placement-by-batching interaction")
        fig.legend(
            [
                Line2D([], [], ls="none", marker=marker, color=REPETITION_COLORS[rep])
                for rep, marker in enumerate(MARKERS)
            ],
            ["R1", "R2", "R3"],
            loc="outside lower center",
            ncol=3,
            frameon=False,
        )
        self.save(fig, "batching-effects")
        fig, axis = plt.subplots(figsize=(6.5, 3.5), layout="constrained")

        for index, (series, color) in enumerate(
            zip(length_series, WORKLOAD_COLORS, strict=True)
        ):
            axis.plot(
                series["xValues"],
                series["values"],
                label=series["name"],
                color=color,
                linestyle="-",
                linewidth=1.8,
                marker=("o", "s", "^", "D")[index],
                markevery=(index * 4, 16),
                markersize=3.8,
                markerfacecolor="white",
                markeredgewidth=0.9,
            )

        axis.set(
            xlabel="Source length (thousand tokens)",
            ylabel="Cumulative fraction of reports",
            ylim=(0, 1.02),
            xlim=(0, 80),
        )
        axis.legend(
            frameon=False, ncol=4, loc="upper center", bbox_to_anchor=(0.5, -0.22)
        )
        self.save(fig, "source-lengths")
        fig, axes = plt.subplots(
            1, 3, figsize=(6.5, 2.85), sharex=True, sharey=True, layout="constrained"
        )

        for axis, profile, identifier in zip(
            axes, PROFILES, ("N07", "N08", "N09"), strict=True
        ):
            for index, (series, color) in enumerate(
                zip(charts[identifier]["series"], COLORS, strict=True)
            ):
                axis.plot(
                    series["xValues"],
                    series["values"],
                    color=color,
                    label=series["name"][0],
                    linestyle="-",
                    linewidth=1.8,
                    marker=("o", "^")[index],
                    markevery=(index * 4, 16),
                    markersize=3.5,
                    markerfacecolor="white",
                )

            axis.axvline(0, color="#777777", ls=":", lw=1)
            axis.set(
                title=profile.title(),
                xlim=(-0.09, 0.09),
                ylim=(0, 1.02),
                xticks=[-0.08, 0, 0.08],
            )

        axes[0].set_ylabel("Cumulative fraction of reports")
        fig.supxlabel("Per-document change in ROUGE-L F1 (width four minus one)")
        axes[2].legend(
            title="Policy", frameon=False, loc="upper left", bbox_to_anchor=(1.02, 1)
        )
        self.save(fig, "quality-distributions")
        fig, axes = plt.subplots(
            2, 1, figsize=(6.5, 7.5), height_ratios=[1.8, 1], layout="constrained"
        )

        for axis, identifier in zip(axes, ("N04", "N05"), strict=True):
            spec = charts[identifier]

            for rep, series in enumerate(spec["series"]):
                axis.scatter(
                    series["values"],
                    [i + (rep - 1) * 0.18 for i in range(len(spec["categories"]))],
                    marker=MARKERS[rep],
                    color=REPETITION_COLORS[rep],
                    label=series["name"],
                    s=22,
                )

            axis.axvline(0, color="#777777", ls=":", lw=1)
            axis.set_yticks(
                range(len(spec["categories"])), spec["categories"], fontsize=8.5
            )
            axis.invert_yaxis()
            axis.set_xlim(-15, 15)
            axis.set_xticks([-15, -10, -5, 0, 5, 10, 15])
            axis.grid(axis="x", alpha=0.2)

        axes[0].set_title("Scalar K=12 conditions")
        axes[1].set_title("K=3 control, batching and natural conditions")
        axes[1].set_xlabel("Deviation from own condition median (%)")
        axes[0].legend(frameon=False, ncol=3, loc="lower right")
        self.save(fig, "all-run-variation")
        fig, axis = plt.subplots(figsize=(6.5, 3.25), layout="constrained")
        bottom = [0.0] * 6

        for width, color in zip(range(1, 5), BATCH_COLORS, strict=True):
            fractions = [cell[width - 1] for cell in histogram]
            axis.bar(
                labels,
                fractions,
                bottom=bottom,
                color=color,
                edgecolor="white",
                linewidth=0.5,
                label=f"Width {width}",
            )
            bottom = [old + value for old, value in zip(bottom, fractions, strict=True)]

        axis.set(ylabel="Fraction of physical chunk batches", ylim=(0, 1.02))
        axis.tick_params(axis="x", labelsize=9)
        axis.legend(
            ncol=4, frameon=False, loc="upper center", bbox_to_anchor=(0.5, 1.18)
        )
        self.save(fig, "batch-widths")
        payload = dict(
            source="evidence/full-study/study.json",
            source_sha256=hashlib.sha256(source.read_bytes()).hexdigest(),
            charts=charts,
        )
        (self.data / "comparison_data.json").write_text(
            json.dumps(payload, indent=2) + "\n"
        )
        print(
            "Verified 84 runs, 28 conditions, six 48-document quality contrasts; wrote six vector figures and shared chart data"
        )
