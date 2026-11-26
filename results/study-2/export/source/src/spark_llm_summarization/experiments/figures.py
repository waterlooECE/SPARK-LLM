"""Static publication figures from the export's retained numeric observations."""

from collections import defaultdict
import textwrap

from spark_llm_summarization.experiments.export_data import DELAYS
from spark_llm_summarization.experiments.chart_style import (
    BAR_COLORS,
    WATERLOO_COLORS,
    series_style,
)


PURPOSES = dict(
    benchmark="Benchmark",
    calibration="Calibration (not benchmark)",
    development_correctness="Development correctness (not benchmark)",
)
LABELS = dict(
    complete_job_seconds="Complete job (s)",
    documents_per_second="Documents / s",
    documents_per_allocated_gpu_hour="Documents / allocated GPU-hour",
    seconds_saved="Seconds saved",
    percent_time_saved="Time saved (%)",
    balanced_over_equal_count_speedup="B over A speedup",
    log_time_ratio="ln(T_A / T_B)",
    speedup="Speedup",
    efficiency="Strong-scaling efficiency",
    weak_time_efficiency="Weak time efficiency",
    time_ratio_to_one_gpu="Time / one-GPU time",
    change_in_policy_benefit_seconds="Change in B benefit (s)",
    seconds_saved_including_overhead="Seconds saved, including overhead",
)


def _figure(width, height):
    from matplotlib.backends.backend_agg import FigureCanvasAgg
    from matplotlib.figure import Figure

    figure = Figure(figsize=(width, height), layout="constrained")
    FigureCanvasAgg(figure)

    return figure


def _save(figure, directory, name):
    figure.savefig(
        directory / (name + ".pdf"),
        metadata={
            "Creator": "Spark LLM result exporter",
            "CreationDate": None,
            "ModDate": None,
        },
    )
    figure.savefig(
        directory / (name + ".png"),
        dpi=160,
        metadata={"Software": "Spark LLM result exporter"},
    )
    figure.clear()

    return [name + ".pdf", name + ".png"]


def _condition_metric_panel(
    axis, conditions, observations, metric, *, work_aware=False
):
    """Show every available repetition and the condition's observed range."""
    for position, condition in enumerate(conditions):
        style = series_style(condition["policy"])
        values = [
            row[metric]
            for row in observations
            if row["condition_id"] == condition["condition_id"]
            and row.get(metric) is not None
        ]

        if not values:
            axis.text(
                0.02,
                position,
                "NA",
                transform=axis.get_yaxis_transform(),
                va="center",
                color="gray",
            )
            continue

        offsets = [
            (index - (len(values) - 1) / 2) * 0.06
            for index in range(len(values))
        ]
        marker = {"marker": style["marker"]} if work_aware else {}
        axis.scatter(
            values,
            [position + offset for offset in offsets],
            s=16,
            color=style["color"],
            alpha=0.65,
            zorder=3,
            **marker,
        )
        statistics = condition["statistics"]
        if work_aware and metric in condition["work_aware_statistics"]:
            statistics = condition["work_aware_statistics"]

        stats = statistics[metric]
        axis.plot(
            [stats["minimum"], stats["maximum"]],
            [position, position],
            color="black",
            linewidth=1,
        )
        axis.scatter(
            [stats["median"]],
            [position],
            marker="D",
            color="black",
            s=23,
            zorder=4,
        )


def _performance(data, directory, banner):
    groups = defaultdict(list)
    successful = [row for row in data["runs"] if row["state"] == "success"]

    for condition in data["conditions"]:
        groups[(condition["profile"], condition["manifest_sha256"])].append(condition)

    paths = []

    for (profile, manifest), conditions in sorted(groups.items()):
        members = {row["condition_id"] for row in conditions}
        observations = [row for row in successful if row["condition_id"] in members]

        if not observations:
            continue

        figure = _figure(12.8, max(3.5, 1.8 + 0.43 * len(conditions)))
        axes = figure.subplots(1, 3, sharey=True)
        for axis, metric in zip(
            axes,
            (
                "complete_job_seconds",
                "documents_per_second",
                "documents_per_allocated_gpu_hour",
            ),
        ):
            _condition_metric_panel(axis, conditions, observations, metric)

            axis.set_xlabel(LABELS[metric])
            axis.set_xlim(left=0)
            axis.grid(axis="x", alpha=0.25)

        axes[0].set_yticks(
            range(len(conditions)),
            [
                textwrap.fill(row["condition_id"], 34)
                + f"  [{row['completed_repetitions']}/{row['expected_repetitions']}]"
                for row in conditions
            ],
        )
        axes[0].invert_yaxis()
        figure.suptitle(
            f"{banner}\n{profile} workload {manifest[:10]} | dots: repetitions; diamond/range: median/min-max"
        )
        paths.extend(_save(figure, directory, f"performance-{profile}-{manifest[:10]}"))

    return paths


def _work_aware(data, directory, banner):
    """Pair whole-job throughput with generated work and realized chunk batching."""
    groups = defaultdict(list)
    successful = [row for row in data["runs"] if row["state"] == "success"]

    for condition in data["conditions"]:
        groups[(condition["profile"], condition["manifest_sha256"])].append(condition)

    metrics = (
        ("source_tokens_per_second", "Source tokens / complete-job s"),
        ("work_generated_tokens", "Generated tokens (chunk + merge)"),
        ("mean_chunk_batch_width", "Mean actual chunk batch width"),
        ("padding_input_slot_percent", "Chunk input padding (%)"),
    )
    paths = []

    for (profile, manifest), conditions in sorted(groups.items()):
        if any("work_aware_statistics" not in condition for condition in conditions):
            continue

        members = {row["condition_id"] for row in conditions}
        observations = [row for row in successful if row["condition_id"] in members]
        if not observations:
            continue

        figure = _figure(15.4, max(4.1, 2.3 + 0.43 * len(conditions)))
        axes = figure.subplots(1, len(metrics), sharey=True)
        for axis, (metric, label) in zip(axes, metrics):
            _condition_metric_panel(
                axis, conditions, observations, metric, work_aware=True
            )
            axis.set_xlabel(label)
            right_limit = axis.get_xlim()[1]
            axis.set_xlim(left=-0.04 * right_limit)
            axis.grid(axis="x", alpha=0.25)

        axes[0].set_yticks(
            range(len(conditions)),
            [
                textwrap.fill(row["condition_id"], 34)
                + f"  [{row['completed_repetitions']}/{row['expected_repetitions']}]"
                for row in conditions
            ],
        )
        axes[0].invert_yaxis()
        figure.suptitle(
            f"{banner}\n{profile} workload {manifest[:10]}\n"
            "Markers: repetitions; diamond/range: median/min-max, not confidence intervals\n"
            "Generated work can differ; throughput is not normalized for generated work"
        )
        paths.extend(_save(figure, directory, f"work-aware-{profile}-{manifest[:10]}"))

    return paths


def _comparisons(data, directory, banner):
    groups = defaultdict(list)

    for point in data["comparisons"]:
        groups[(point["kind"], point["comparison_id"])].append(point)

    paths = []

    for (kind, identifier), points in sorted(groups.items()):
        if not any(point["observations"] for point in points):
            continue

        metrics = sorted({row["metric"] for row in points})
        figure = _figure(max(8.8, 4.4 * len(metrics)), 4.7)
        axes = figure.subplots(1, len(metrics), squeeze=False)[0]
        for axis, metric in zip(axes, metrics):
            selected = [row for row in points if row["metric"] == metric]
            levels = sorted({row["level"] for row in selected})
            series = sorted({row["series"] for row in selected})
            spacing = min(
                (b - a for a, b in zip(levels, levels[1:])), default=max(1, levels[0])
            )
            for index, label in enumerate(series):
                local = {
                    row["level"]: row for row in selected if row["series"] == label
                }
                medians = [
                    (
                        local[level]["statistics"]["median"]
                        if level in local and local[level]["observations"]
                        else float("nan")
                    )
                    for level in levels
                ]
                style = series_style(label, index)
                color = style["color"]
                axis.plot(
                    levels,
                    medians,
                    markersize=5,
                    linewidth=1.9,
                    drawstyle="default",
                    label=label,
                    **style,
                )
                for level in levels:
                    point = local.get(level)

                    if point is None or not point["observations"]:
                        axis.text(
                            level,
                            0.03 + index * 0.055,
                            "NA",
                            transform=axis.get_xaxis_transform(),
                            ha="center",
                            fontsize=7,
                            color=color,
                        )
                        continue

                    stats = point["statistics"]
                    values = [row["value"] for row in point["observations"]]
                    offsets = [
                        (i - (len(values) - 1) / 2) * spacing * 0.025
                        for i in range(len(values))
                    ]
                    axis.scatter(
                        [level + offset for offset in offsets],
                        values,
                        s=15,
                        color=color,
                        alpha=0.65,
                    )
                    axis.errorbar(
                        level,
                        stats["median"],
                        yerr=[
                            [stats["median"] - stats["minimum"]],
                            [stats["maximum"] - stats["median"]],
                        ],
                        color=color,
                        capsize=3,
                    )
                    axis.annotate(
                        f"{stats['n']}/{point['expected_repetitions']}",
                        (level, stats["maximum"]),
                        xytext=(3, 7 + index * 10),
                        textcoords="offset points",
                        fontsize=7,
                    )

            axis.set_xticks(levels)
            axis.set_xlim(levels[0] - 0.2 * spacing, levels[-1] + 0.2 * spacing)
            axis.set_ylabel(LABELS[metric])
            if metric == "log_time_ratio":
                axis.axhline(0, color="gray", linewidth=0.8, zorder=0)
                axis.margins(y=0.12)

            axis.set_xlabel(
                {
                    "chunk_batching": "Source chunk tokens",
                    "chunk_size": "Source chunk tokens",
                    "scalar_chunk_size": "Source chunk tokens",
                    "input_volume_longer_input": "Source tokens in the scalar input",
                    "input_volume_wider_batch": "Requested short-chunk batch width",
                    "input_volume_equal_source_tokens": "Nominal source tokens per full call",
                    "workload_size": "Documents",
                    "batching_interaction": "Higher requested batch width",
                    "partition_count": "Higher partition count",
                    "quantization": "Requested chunk batch width",
                    "quantization_batching": "Requested chunk batch width",
                }.get(kind, "GPU workers")
            )
            axis.grid(alpha=0.25)
            axis.legend(fontsize=7)

        selected_conditions = [
            row
            for row in data["conditions"]
            if row["condition_id"] in points[0]["condition_ids"]
        ]
        context = []
        for key, label in (
            ("profile", "workload"),
            ("gpu_workers", "p"),
            ("partitions", "K"),
            ("chunk_width", "batch"),
            ("chunk_source_tokens", "chunk"),
            ("document_count", "N"),
        ):
            values = {row[key] for row in selected_conditions if key in row}

            if len(values) == 1:
                context.append(f"{label}={next(iter(values))}")

        figure.suptitle(
            f"{banner}\n{kind.replace('_', ' ')}: {identifier}\n"
            + " | ".join(context)
            + "\nMatched repetitions; ranges are min-max, not confidence intervals"
        )
        paths.extend(_save(figure, directory, f"comparison-{kind}-{identifier}"))

    return paths


def _heterogeneity(data, directory, banner):
    groups = defaultdict(list)

    for condition in data["conditions"]:
        if condition.get("heterogeneity_key"):
            groups[condition["heterogeneity_key"]].append(condition)

    paths = []

    for identifier, conditions in sorted(groups.items()):
        profiles = {row["profile"] for row in conditions}
        cells = {(row["policy"], row["profile"]) for row in conditions}
        totals = [row["source_tokens"] for row in conditions]
        tolerance = conditions[0]["source_token_tolerance"]

        if (
            len(profiles) < 2
            or len(cells) != len(conditions)
            or tolerance is None
            or max(totals) / min(totals) - 1 > tolerance
        ):
            continue

        if any(
            len(
                {
                    row["manifest_sha256"]
                    for row in conditions
                    if row["profile"] == profile
                }
            )
            != 1
            for profile in profiles
        ):
            continue

        if not any(row["completed_repetitions"] for row in conditions):
            continue

        figure = _figure(10, 4.2)
        axes = figure.subplots(1, 2)
        for axis, metric in zip(axes, ("complete_job_seconds", "documents_per_second")):
            for policy_index, policy in enumerate(
                sorted({row["policy"] for row in conditions})
            ):
                local = sorted(
                    (row for row in conditions if row["policy"] == policy),
                    key=lambda row: row["source_length_cv"],
                )
                xs = [row["source_length_cv"] for row in local]
                (line,) = axis.plot(
                    xs,
                    [
                        (
                            row["statistics"][metric]["median"]
                            if row["completed_repetitions"]
                            else float("nan")
                        )
                        for row in local
                    ],
                    drawstyle="default",
                    linewidth=1.9,
                    label=policy.replace("_", " "),
                    **series_style(policy, policy_index),
                )
                for row in local:
                    stats = row["statistics"][metric]

                    if stats["n"]:
                        observations = [
                            run[metric]
                            for run in data["runs"]
                            if run["state"] == "success"
                            and run["condition_id"] == row["condition_id"]
                        ]
                        axis.scatter(
                            [row["source_length_cv"]] * len(observations),
                            observations,
                            s=12,
                            alpha=0.5,
                            color=line.get_color(),
                        )
                        axis.errorbar(
                            row["source_length_cv"],
                            stats["median"],
                            yerr=[
                                [stats["median"] - stats["minimum"]],
                                [stats["maximum"] - stats["median"]],
                            ],
                            color=line.get_color(),
                            capsize=3,
                        )
                        axis.annotate(
                            f"{row['profile']} {stats['n']}/{row['expected_repetitions']}",
                            (row["source_length_cv"], stats["maximum"]),
                            xytext=(2, 6 if policy_index == 0 else -13),
                            textcoords="offset points",
                            fontsize=7,
                        )
                    else:
                        axis.text(
                            row["source_length_cv"],
                            0.03,
                            f"{row['profile']}: NA",
                            transform=axis.get_xaxis_transform(),
                            fontsize=7,
                        )

            axis.set_xlabel("Observed source-length coefficient of variation")
            axis.set_ylabel(LABELS[metric])
            axis.set_ylim(bottom=0)
            axis.grid(alpha=0.25)
            axis.legend(fontsize=7)

        fixed = conditions[0]
        figure.suptitle(
            f"{banner}\nLength variability | p={fixed['gpu_workers']}, K={fixed['partitions']}, "
            f"batch={fixed['chunk_width']}, chunk={fixed['chunk_source_tokens']}\n"
            "Matched counts/source volume; report content and generated work can differ"
        )
        paths.extend(_save(figure, directory, "heterogeneity-" + identifier))

    return paths


def _diagnostics(data, directory, banner):
    from matplotlib.patches import Patch

    paths = []
    names = ("Admission", "Queue", "Preparation", "Generation", "Output")

    for row in data["diagnostics"]:
        hosts = row["gpu_hosts"]
        chain = row["observed_chain"]
        figure = _figure(12.8, max(4.3, 2.4 + 0.28 * (len(hosts) + len(chain))))
        task_axis, chain_axis = figure.subplots(1, 2)
        aligned = [
            call
            for call in row["gpu_intervals"]
            if call["start"] is not None and call["end"] is not None
        ]
        for call in aligned:
            task_axis.barh(
                hosts.index(call["host"]),
                call["end"][1] - call["start"][0],
                left=call["start"][0],
                height=0.45,
                color="lightgray",
            )

        for call in aligned:
            lower, upper = call["start"][1], call["end"][0]

            if upper > lower:
                task_axis.barh(
                    hosts.index(call["host"]),
                    upper - lower,
                    left=lower,
                    height=0.45,
                    color=(
                        BAR_COLORS[0]
                        if call["call_id"].rsplit("/", 1)[-1].startswith("chunk:")
                        else BAR_COLORS[1]
                    ),
                )

        labels = []
        for host in hosts:
            local = [call for call in row["gpu_intervals"] if call["host"] == host]
            labels.append(
                host
                + (
                    " (unaligned)"
                    if local and not any(call["host"] == host for call in aligned)
                    else " (no document generation)" if not local else ""
                )
            )

        task_axis.set_yticks(range(len(hosts)), labels)
        task_axis.set_xlabel("Seconds from job start, with clock-alignment bounds")
        task_axis.set_title(
            "Document GPU generation intervals\nGray edges: alignment uncertainty; missing bounds stay unmapped"
        )
        task_axis.legend(
            handles=[
                Patch(color=BAR_COLORS[0], label="Chunks"),
                Patch(color=BAR_COLORS[1], label="Merges"),
                Patch(color="lightgray", label="Alignment bounds"),
            ],
            fontsize=7,
            loc="upper left",
            bbox_to_anchor=(0, -0.17),
            ncols=3,
        )
        for position, call in enumerate(chain):
            left = 0
            for index, key in enumerate(DELAYS):
                chain_axis.barh(
                    position,
                    call[key],
                    left=left,
                    height=0.6,
                    color=BAR_COLORS[index % len(BAR_COLORS)],
                    label=names[index] if position == 0 else None,
                )
                left += call[key]

        chain_axis.set_yticks(
            range(len(chain)), [textwrap.fill(call["call_id"], 34) for call in chain]
        )
        chain_axis.invert_yaxis()
        chain_axis.set_xlabel("Seconds within each call's ready-to-output interval")
        chain_axis.set_title(
            "Observed terminal dependency chain\nRows may overlap in wall time; do not sum into job time"
        )
        chain_axis.legend(
            fontsize=7, loc="upper left", bbox_to_anchor=(0, -0.17), ncols=3
        )
        for axis in (task_axis, chain_axis):
            axis.grid(axis="x", alpha=0.25)
            axis.set_axisbelow(True)

        figure.suptitle(
            f"{banner}\n{row['condition_id']}: {row['run_id']}\nRepresentative run nearest median complete-job time"
        )
        paths.extend(_save(figure, directory, "diagnostics-" + row["condition_id"]))

    return paths


def render_figures(data, directory):
    try:
        import matplotlib
    except ImportError as exc:
        raise RuntimeError(
            "Install the pinned analysis extra to render figures"
        ) from exc

    from cycler import cycler

    directory.mkdir()
    banner = PURPOSES[data["purpose"]] + " | " + data["campaign_id"]

    if not data["complete"]:
        banner += " | INCOMPLETE"

    with matplotlib.rc_context():
        matplotlib.rcdefaults()
        matplotlib.rcParams.update(
            {
                "font.family": "DejaVu Sans",
                "font.size": 9,
                "axes.titlesize": 9,
                "figure.titlesize": 10,
                "pdf.fonttype": 42,
                "text.usetex": False,
                "axes.prop_cycle": cycler(color=WATERLOO_COLORS),
            }
        )

        return (
            _performance(data, directory, banner)
            + _work_aware(data, directory, banner)
            + _heterogeneity(data, directory, banner)
            + _comparisons(data, directory, banner)
            + _diagnostics(data, directory, banner)
        )
