"""Study figures and data for the paper and presentation."""

from collections import defaultdict
import csv
import hashlib
import json
from pathlib import Path

from .style import REPETITION_COLORS, save_plot
from statistics import median, stdev
import tarfile
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

COLORS = {"equal_count": "#0072B2", "token_balanced": "#D55E00"}
LABELS = {"equal_count": "A: equal count", "token_balanced": "B: token balanced"}
PROFILES = ("low", "moderate", "high")
POLICIES = tuple(COLORS)
INPUTS = (
    "docs/report/data/completed-study.json",
    "evidence/full-study/study.json",
    "evidence/full-study/principal.tar.gz",
    "evidence/full-study/natural.tar.gz",
    "evidence/execution-policy/stage-diagnostics.json",
    "evidence/execution-policy/export/tables/execution-policy-pairs.csv",
)


class StudyAssets:
    """Generate study publication assets from retained local evidence."""

    def __init__(self, root: Path, output: Path):
        self.root = root
        self.report = output
        self.data = output / "data"

    def save_figure(self, figure, name):
        save_plot(figure, self.report, name)

    def read_json(self, path):
        return json.loads(path.read_text())

    def digest(self, path):
        with path.open("rb") as stream:
            return hashlib.file_digest(stream, "sha256").hexdigest()

    def write_json(self, path, data):
        path.write_text(json.dumps(data, indent=2) + "\n")

    def table(self, name, columns, header, rows):
        text = [
            "\\begin{tabular}{" + columns + "}",
            "\\toprule",
            " & ".join(header) + " \\\\",
            "\\midrule",
        ]
        text.extend((" & ".join(map(str, row)) + " \\\\" for row in rows))
        text.extend(["\\bottomrule", "\\end{tabular}", ""])
        (self.report / "tables" / f"{name}.tex").write_text("\n".join(text))

    def interval(self, values, digits=1):
        return f"{median(values):.{digits}f} [{min(values):.{digits}f}, {max(values):.{digits}f}]"

    def load_workloads(self):
        workloads, layouts, sources = ({}, {}, {})

        for label in ("principal", "natural"):
            bundle = f"evidence/full-study/{label}.tar.gz"

            with tarfile.open(self.root / bundle) as archive:
                plan = json.load(archive.extractfile("results/plan.json"))

                for condition in plan["conditions"]:
                    profile = condition["profile"]

                    if profile not in workloads:
                        member = "results/" + condition["manifest"]
                        workloads[profile] = json.load(archive.extractfile(member))
                        sources[profile] = {"archive": bundle, "member": member}

                    key = (profile, condition["policy"], condition["partitions"])

                    if key not in layouts:
                        member = "results/" + condition["assignments"]
                        layout = json.load(archive.extractfile(member))
                        layout["evidence_archive"] = bundle
                        layout["archive_member"] = member
                        layouts[key] = layout

        return (workloads, layouts, sources)

    def partition_loads(self, layouts):
        figure, axes = plt.subplots(
            1, 3, figsize=(7.5, 2.8), sharey=True, layout="constrained"
        )

        for axis, profile in zip(axes, PROFILES):
            for policy in POLICIES:
                values = [0] * 12

                for row in layouts[profile, policy, 12]["assignments"]:
                    values[row["partition_id"]] += row["source_token_count"]

                axis.plot(
                    range(1, 13),
                    np.array(values) / 1000,
                    "o-",
                    color=COLORS[policy],
                    markersize=3.5,
                    linewidth=1,
                    label=LABELS[policy],
                )

            axis.axhline(488256 / 12000, color="#777777", linestyle=":", linewidth=1)
            axis.set(
                title=profile.capitalize(),
                xlabel="Partition ID + 1",
                xticks=(1, 4, 8, 12),
                ylim=(0, 85),
            )

        axes[0].set_ylabel("Assigned source tokens (thousands)")
        axes[-1].legend(fontsize=9, loc="upper right")
        self.save_figure(figure, "partition-loads")

    def policy_effects(self, select):
        figure, axes = plt.subplots(
            1, 3, figsize=(7.5, 2.9), sharey=True, layout="constrained"
        )

        for axis, profile in zip(axes, PROFILES):
            axis.axhline(0, color="#555555", linewidth=1)

            for workers in (1, 2, 3):
                a = select(profile, "equal_count", workers)
                b = select(profile, "token_balanced", workers)
                values = [
                    100
                    * (x["complete_job_seconds"] - y["complete_job_seconds"])
                    / x["complete_job_seconds"]
                    for x, y in zip(a, b)
                ]
                axis.vlines(workers, min(values), max(values), color="#94a3b8", lw=2)

                for index, value in enumerate(values):
                    axis.scatter(
                        workers + (index - 1) * 0.08,
                        value,
                        marker=("o", "s", "^")[index],
                        s=35,
                        color=REPETITION_COLORS[index],
                        label=f"Repetition {index + 1}" if workers == 1 else None,
                    )

                axis.plot(workers, median(values), marker="_", color="black", ms=18)

            axis.set(
                title=profile.capitalize(),
                xlabel="GPU workers p",
                xticks=(1, 2, 3),
                xlim=(0.6, 3.4),
                ylim=(-3, 13),
            )

        axes[0].set_ylabel("Paired job time saved by B (%)")
        axes[0].legend(fontsize=9, loc="upper left")
        self.save_figure(figure, "policy-effects")

    def tails_and_granularity(self, select):
        figure, axes = plt.subplots(1, 2, figsize=(7.5, 3.0), layout="constrained")

        for policy in POLICIES:
            rows = select("high", policy, 3)
            axes[0].plot(
                (1, 2, 3),
                [r["final_worker_only_seconds"] for r in rows],
                "o-",
                color=COLORS[policy],
                label=LABELS[policy],
            )

            for k, offset in ((3, -0.08), (12, 0.08)):
                values = [
                    r["complete_job_seconds"] for r in select("high", policy, 3, k)
                ]
                position = (0 if policy == "equal_count" else 1) + (0 if k == 3 else 2)
                axes[1].vlines(
                    position, min(values), max(values), color=COLORS[policy], lw=2
                )
                axes[1].scatter(
                    [position - 0.08, position, position + 0.08],
                    values,
                    color=COLORS[policy],
                    s=25,
                )
                axes[1].plot(position, median(values), marker="_", color="black", ms=18)

        axes[0].set(
            title="(a) Native task completion tail: K = 12",
            xlabel="Repetition",
            ylabel="Final-worker-only interval (s)",
            xticks=(1, 2, 3),
            ylim=(0, 110),
        )
        axes[0].legend(fontsize=9)
        axes[1].set(
            title="(b) Complete-job time: K = 3 versus 12",
            ylabel="Complete-job time (s)",
            xticks=(0, 1, 2, 3),
            xticklabels=("A, K=3", "B, K=3", "A, K=12", "B, K=12"),
            xlim=(-0.5, 3.5),
            ylim=(375, 455),
        )
        self.save_figure(figure, "tails-and-granularity")

    def quality_figure(self, quality_rows):
        figure, axes = plt.subplots(
            1,
            2,
            figsize=(7.5, 3.2),
            layout="constrained",
            gridspec_kw={"width_ratios": [1, 1.45]},
        )
        names = [f"{r['profile'].capitalize()} {r['policy']}" for r in quality_rows]
        positions = np.arange(len(names))
        axes[0].barh(
            positions,
            [r["changed"] for r in quality_rows],
            color=[
                COLORS[POLICIES[0 if r["policy"] == "A" else 1]] for r in quality_rows
            ],
            height=0.6,
        )
        axes[0].set(
            yticks=positions,
            yticklabels=names,
            xlim=(0, 48),
            xlabel="Changed final summaries / 48",
            title="(a) Text changes",
        )

        for metric, offset, color, marker in zip(
            ("rouge1", "rouge2", "rougeL"),
            (-0.18, 0, 0.18),
            REPETITION_COLORS,
            ("o", "s", "^"),
        ):
            axes[1].scatter(
                [r[metric] for r in quality_rows],
                positions + offset,
                color=color,
                marker=marker,
                label=metric.replace("rouge", "ROUGE-"),
                s=32,
            )

        axes[1].axvline(0, color="#777777", linewidth=1)
        axes[1].set(
            yticks=positions,
            yticklabels=names,
            xlabel="Width four minus width one (macro F1)",
            title="(b) Reference-overlap changes",
        )
        axes[1].legend(fontsize=9, loc="lower left")

        for axis in axes:
            axis.invert_yaxis()

        self.save_figure(figure, "batching-quality")

    def write_evidence_registers(self, rows, layouts, claims):
        """Retain exact run IDs and archive members for future report/presentation review."""
        execution = self.read_json(
            self.root / "evidence/execution-policy/stage-diagnostics.json"
        )
        claims["E11"] = [
            {"campaign_id": execution["campaign_id"], "run_id": row["run_id"]}
            for row in execution["observations"]
        ]
        self.write_json(self.data / "claim_sources.json", claims)
        self.write_json(
            self.data / "layout_sources.json",
            [
                {
                    "profile": profile,
                    "policy": policy,
                    "partitions": partitions,
                    "archive": value["evidence_archive"],
                    "member": value["archive_member"],
                }
                for (profile, policy, partitions), value in sorted(layouts.items())
            ],
        )
        register = [dict(row) for row in rows]

        for row in execution["observations"]:
            register.append(
                dict(
                    campaign="execution-policy",
                    campaign_id=execution["campaign_id"],
                    run_id=row["run_id"],
                    condition_id=row["run_id"][5:],
                    profile="high",
                    policy="token_balanced",
                    gpu_workers=3,
                    partitions=12,
                    chunk_width=1,
                    repetition=row["repetition"],
                    complete_job_seconds=row["complete_job_seconds"],
                    source_tokens=488256,
                    generated_tokens=row["work"]["generated_tokens"],
                )
            )

        fields = (
            "campaign",
            "campaign_id",
            "run_id",
            "condition_id",
            "profile",
            "policy",
            "gpu_workers",
            "partitions",
            "chunk_width",
            "repetition",
            "complete_job_seconds",
            "source_tokens",
            "generated_tokens",
            "source_archive",
            "timing_member",
            "config_member",
        )

        for row in register:
            if row["campaign"] == "execution-policy":
                archive = "evidence/execution-policy/campaign.tar.gz"
            else:
                archive = f"evidence/full-study/{row['campaign']}.tar.gz"

            prefix = f"results/attempts/{row['run_id']}/attempt-0001/result"
            row.update(
                source_archive=archive,
                timing_member=f"{prefix}/timing.json",
                config_member=f"{prefix}/resolved-config.json",
            )

        with (self.data / "run_register.csv").open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=fields)
            writer.writeheader()
            writer.writerows(({key: row[key] for key in fields} for row in register))

    def write_workload_table(self, workloads, select):
        """Render source-derived counts separately from measured runtime tables."""
        workload_rows = []

        for profile in (*PROFILES, "natural"):
            stats = workloads[profile]["statistics"]
            sample = select(profile, "equal_count", 3)[0]
            workload_rows.append(
                (
                    profile.capitalize(),
                    stats["document_count"],
                    f"{stats['total_source_tokens']:,}",
                    f"{stats['length_cv']:.3f}",
                    f"{stats['source_counts']['GAO']}/{stats['source_counts']['CRS']}",
                    f"{sample['chunk_calls']}/{sample['merge_calls']}",
                )
            )

        self.table(
            "workloads",
            "lrrrrr",
            ("Workload", "Reports", "Source tokens", "CV", "GAO/CRS", "Chunk/merge"),
            workload_rows,
        )

    def write_scalar_tables(self, select):
        """Derive scalar paired effects and per-policy scaling summaries."""
        runtime_rows, scaling_rows = ([], [])
        paired = {}

        for profile in PROFILES:
            for workers in (1, 2, 3):
                a, b = [select(profile, policy, workers) for policy in POLICIES]
                values = [
                    100
                    * (x["complete_job_seconds"] - y["complete_job_seconds"])
                    / x["complete_job_seconds"]
                    for x, y in zip(a, b)
                ]
                paired[profile, workers] = values
                runtime_rows.append(
                    (
                        profile.capitalize(),
                        workers,
                        f"{median((r['complete_job_seconds'] for r in a)):.1f}",
                        f"{median((r['complete_job_seconds'] for r in b)):.1f}",
                        self.interval(values),
                    )
                )

            for policy in POLICIES:
                one = select(profile, policy, 1)
                three = select(profile, policy, 3)
                speedups = [
                    a["complete_job_seconds"] / b["complete_job_seconds"]
                    for a, b in zip(one, three)
                ]
                scaling_rows.append(
                    (
                        profile.capitalize(),
                        "A" if policy == POLICIES[0] else "B",
                        self.interval(speedups, 2),
                        f"{median(speedups) / 3:.3f}",
                        f"{median((r['documents_per_allocated_gpu_hour'] for r in three)):.1f}",
                    )
                )

        self.table(
            "scalar-runtime",
            "llrrl",
            ("Workload", "$p$", "A time (s)", "B time (s)", "B saving (\\%)"),
            runtime_rows,
        )
        self.table(
            "scaling",
            "lllrr",
            ("Workload", "Policy", "$S_3$ [min, max]", "$E_3$", "Reports/GPU-h"),
            scaling_rows,
        )
        return paired

    def write_batching_tables(self, study, select):
        """Keep timing, physical-batch accounting and text changes distinct."""
        quality_rows, batching_rows, occupancy_rows = ([], [], [])

        for profile in ("low", "high", "natural"):
            label = "natural" if profile == "natural" else "principal"
            comparisons = study["quality"][label]["comparisons"]

            for policy in POLICIES:
                letter = "A" if policy == POLICIES[0] else "B"
                one = select(profile, policy, 3)
                four = select(profile, policy, 3, 12, 4)
                speedups = [
                    a["complete_job_seconds"] / b["complete_job_seconds"]
                    for a, b in zip(one, four)
                ]
                batching_rows.append(
                    (
                        profile.capitalize(),
                        letter,
                        f"{median((r['complete_job_seconds'] for r in one)):.1f}",
                        f"{median((r['complete_job_seconds'] for r in four)):.1f}",
                        self.interval(speedups, 2),
                    )
                )
                occupancy_rows.append(
                    (
                        profile.capitalize(),
                        letter,
                        f"{median((r['mean_chunk_batch_width'] for r in four)):.2f}",
                        f"{median((r['padding_input_slot_percent'] for r in four)):.1f}",
                        f"{median((r['inactive_generation_slot_percent'] for r in four)):.1f}",
                        f"{median((r['merge_generation_percent'] for r in four)):.1f}",
                    )
                )
                pair = next(
                    (
                        c
                        for c in comparisons
                        if c["baseline_run"] == one[0]["run_id"]
                        and c["candidate_run"] == four[0]["run_id"]
                    )
                )
                quality_rows.append(
                    dict(
                        profile=profile,
                        policy=letter,
                        changed=pair["changed_documents"],
                        **{
                            m: pair["f1_differences"][m]["mean"]
                            for m in ("rouge1", "rouge2", "rougeL")
                        },
                    )
                )

        self.table(
            "batching",
            "llrrl",
            ("Workload", "Policy", "$B=1$ (s)", "$B=4$ (s)", "Paired speedup"),
            batching_rows,
        )
        self.table(
            "occupancy",
            "llrrrr",
            (
                "Workload",
                "Policy",
                "Mean width",
                "Pad (\\%)",
                "EOS (\\%)",
                "Merge (\\%)",
            ),
            occupancy_rows,
        )
        self.table(
            "quality",
            "llrrrr",
            (
                "Workload",
                "Policy",
                "Changed/48",
                "$\\Delta R_1$",
                "$\\Delta R_2$",
                "$\\Delta R_L$",
            ),
            [
                (
                    r["profile"].capitalize(),
                    r["policy"],
                    r["changed"],
                    *(f"{r[m]:+.5f}" for m in ("rouge1", "rouge2", "rougeL")),
                )
                for r in quality_rows
            ],
        )
        self.table(
            "scalar-quality",
            "lrrr",
            ("Workload", "ROUGE-1", "ROUGE-2", "ROUGE-L"),
            [
                (
                    profile.capitalize(),
                    *(
                        f"{select(profile, POLICIES[0], 3)[0][m]:.5f}"
                        for m in ("rouge1_f1", "rouge2_f1", "rouge_l_f1")
                    ),
                )
                for profile in (*PROFILES, "natural")
            ],
        )
        return quality_rows

    def write_control_tables(self, select):
        """Render the competitive partition control and separate execution-policy pairs."""
        partition_rows = []

        for k in (3, 12):
            a, b = [select("high", policy, 3, k) for policy in POLICIES]
            values = [
                100
                * (x["complete_job_seconds"] - y["complete_job_seconds"])
                / x["complete_job_seconds"]
                for x, y in zip(a, b)
            ]
            partition_rows.append(
                (
                    k,
                    self.interval([r["complete_job_seconds"] for r in a]),
                    self.interval([r["complete_job_seconds"] for r in b]),
                    self.interval(values),
                )
            )

        self.table(
            "partitions",
            "rlll",
            ("$K$", "A time (s)", "B time (s)", "B saving (\\%)"),
            partition_rows,
        )

        with (self.root / INPUTS[-1]).open() as stream:
            execution_pairs = list(csv.DictReader(stream))

        execution_rows = []

        for pair in execution_pairs:
            baseline = json.loads(pair["baseline"])
            candidate = json.loads(pair["candidate"])
            baseline_seconds = baseline["complete_job_seconds"]
            candidate_seconds = candidate["complete_job_seconds"]
            percent_saved = (
                100 * (baseline_seconds - candidate_seconds) / baseline_seconds
            )
            execution_rows.append(
                (
                    pair["repetition"],
                    f"{baseline_seconds:.2f}",
                    f"{candidate_seconds:.2f}",
                    f"{float(pair['seconds_saved']):+.2f}",
                    f"{percent_saved:+.2f}",
                )
            )

        self.table(
            "execution-policy",
            "rrrrr",
            ("Repetition", "Document (s)", "Chunks (s)", "Saved (s)", "Saved (\\%)"),
            execution_rows,
        )

    def write_numeric_macros(self, study, rows, select, paired):
        """Generate numerical prose values from the same rows as the tables."""
        all_batch_speedups = [
            effect["speedup"][bound]
            for effect in study["treatment_effects"]
            if effect["treatment"] == "chunk_width"
            for bound in ("minimum", "maximum")
        ]
        scalar = [
            r
            for r in rows
            if r["chunk_width"] == 1
            and r["partitions"] == 12
            and (r["profile"] in PROFILES)
        ]
        four = [r for r in rows if r["chunk_width"] == 4]
        high_a = select("high", POLICIES[0], 3)
        high_b = select("high", POLICIES[1], 3)
        macros = {
            "HighSaving": f"{median(paired['high', 3]):.2f}",
            "HighSavingMin": f"{min(paired['high', 3]):.2f}",
            "HighSavingMax": f"{max(paired['high', 3]):.2f}",
            "HighTimeA": f"{median((r['complete_job_seconds'] for r in high_a)):.1f}",
            "HighTimeB": f"{median((r['complete_job_seconds'] for r in high_b)):.1f}",
            "BatchSpeedMin": f"{min(all_batch_speedups):.2f}",
            "BatchSpeedMax": f"{max(all_batch_speedups):.2f}",
            "MemoryPeak": f"{max((r['peak_device_memory_bytes'] for r in four)) / 2**30:.2f}",
        }

        for name, selected, field, digits in (
            ("Outside", rows, "outside_execution_seconds", 1),
            ("Init", rows, "initialization_warmup_seconds", 1),
            ("Preparation", rows, "corpus_preparation_seconds", 1),
            ("Assignment", rows, "partition_assignment_ms", 2),
            ("ScalarMerge", scalar, "merge_generation_percent", 1),
            ("BatchMerge", four, "merge_generation_percent", 1),
            ("ActualWidth", four, "mean_chunk_batch_width", 2),
            ("TailA", high_a, "final_worker_only_seconds", 1),
            ("TailB", high_b, "final_worker_only_seconds", 1),
        ):
            values = [r[field] for r in selected]
            macros[name + "Min"] = f"{min(values):.{digits}f}"
            macros[name + "Max"] = f"{max(values):.{digits}f}"

        (self.report / "tables/values.tex").write_text(
            "\n".join(
                (
                    f"\\newcommand{{\\{name}}}{{{value}}}"
                    for name, value in macros.items()
                )
            )
            + "\n"
        )
        return macros

    def write_report_metadata(
        self, rows, select, layouts, workload_sources, workloads, quality_rows, macros
    ):
        """Bind generated scientific summaries and assets to their original sources."""
        claims = {
            "E01": rows,
            "E02": [
                r
                for r in rows
                if r["chunk_width"] == 1
                and r["partitions"] == 12
                and (r["profile"] in PROFILES)
            ],
            "E03": [
                r
                for r in rows
                if r["chunk_width"] == 1
                and r["partitions"] == 12
                and (r["profile"] in PROFILES)
            ],
            "E04": select("high", POLICIES[0], 3) + select("high", POLICIES[1], 3),
            "E05": [
                r
                for r in rows
                if r["profile"] == "high"
                and r["gpu_workers"] == 3
                and (r["chunk_width"] == 1)
            ],
            "E06": [
                r
                for r in rows
                if r["gpu_workers"] == 3
                and r["partitions"] == 12
                and (r["profile"] in ("low", "high", "natural"))
            ],
            "E07": [r for r in rows if r["chunk_width"] == 4],
            "E08": [r for r in rows if r["profile"] == "natural"],
            "E09": rows,
            "E10": rows,
        }
        self.write_evidence_registers(
            rows,
            layouts,
            {
                key: [
                    {"campaign_id": r["campaign_id"], "run_id": r["run_id"]}
                    for r in selected
                ]
                for key, selected in claims.items()
            },
        )
        statistics_rows = []
        grouped = defaultdict(list)

        for row in rows:
            grouped[row["condition_id"]].append(row["complete_job_seconds"])

        for condition, values in sorted(grouped.items()):
            statistics_rows.append(
                dict(
                    condition_id=condition,
                    n=len(values),
                    median_seconds=median(values),
                    minimum_seconds=min(values),
                    maximum_seconds=max(values),
                    sample_stdev_seconds=stdev(values),
                )
            )

        self.write_json(
            self.data / "report_data.json",
            {
                "quality_width_changes": quality_rows,
                "condition_statistics": statistics_rows,
                "workload_sources": workload_sources,
                "workload_statistics": {
                    k: v["statistics"] for k, v in workloads.items()
                },
                "macros": macros,
            },
        )
        self.write_json(
            self.data / "layouts.json",
            {
                f"{profile}/{policy}/K{partitions}": layout
                for (profile, policy, partitions), layout in layouts.items()
            },
        )

    def render(self):
        (self.report / "tables").mkdir(exist_ok=True)
        matplotlib.rcParams.update(
            {
                "font.family": "DejaVu Sans",
                "font.size": 9,
                "axes.titlesize": 10,
                "axes.labelsize": 9,
                "axes.spines.top": False,
                "axes.spines.right": False,
                "svg.fonttype": "none",
                "pdf.fonttype": 42,
                "axes.grid": True,
                "grid.alpha": 0.15,
                "axes.axisbelow": True,
            }
        )
        study = self.read_json(self.root / INPUTS[0])
        rows = study["observations"]

        assert rows == self.read_json(self.root / INPUTS[1])["observations"]

        assert len(rows) == 84

        def select(profile, policy, workers, partitions=12, width=1):
            selected = [
                r
                for r in rows
                if r["profile"] == profile
                and r["policy"] == policy
                and (r["gpu_workers"] == workers)
                and (r["partitions"] == partitions)
                and (r["chunk_width"] == width)
            ]
            selected.sort(key=lambda r: r["repetition"])

            assert [r["repetition"] for r in selected] == [1, 2, 3]

            return selected

        workloads, layouts, workload_sources = self.load_workloads()
        self.write_workload_table(workloads, select)
        paired = self.write_scalar_tables(select)
        quality_rows = self.write_batching_tables(study, select)
        self.write_control_tables(select)
        macros = self.write_numeric_macros(study, rows, select, paired)
        self.partition_loads(layouts)
        self.policy_effects(select)
        self.tails_and_granularity(select)
        self.quality_figure(quality_rows)
        self.write_report_metadata(
            rows, select, layouts, workload_sources, workloads, quality_rows, macros
        )
        print(
            "Generated study figures, tables, numerical macros and evidence registers."
        )
