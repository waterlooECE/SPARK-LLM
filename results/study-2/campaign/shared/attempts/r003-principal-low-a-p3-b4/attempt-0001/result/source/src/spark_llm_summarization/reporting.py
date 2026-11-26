"""Standard-library report tables derived from checked study observations."""

import statistics


def interval(values, digits):
    return (
        f"{statistics.median(values):.{digits}f} "
        f"[{min(values):.{digits}f}, {max(values):.{digits}f}]"
    )


def write_table(output, name, headers, values, layout, caption):
    lines = [
        r"\begin{table}[htbp]",
        r"\centering",
        r"\small",
        r"\begin{tabular}{" + layout + "}",
        r"\hline",
        " & ".join(headers) + r" \\",
        r"\hline",
    ]
    lines += [" & ".join(map(str, row)) + r" \\" for row in values]
    lines += [
        r"\hline",
        r"\end{tabular}",
        r"\caption{" + caption + "}",
        r"\label{tab:" + name + "}",
        r"\end{table}",
    ]
    (output / (name + ".tex")).write_text("\n".join(lines) + "\n")


def write_execution_policy_tables(source, summary):
    """Publish all matched execution-policy pairs from the checked benchmark export."""
    groups = summary.get("execution_policy_comparisons", [])
    if len(groups) != 1:
        raise ValueError("The execution-policy report needs one complete comparison")

    group = groups[0]
    pairs = sorted(group["repetitions"], key=lambda pair: pair["repetition"])
    if (
        not group["complete"]
        or group["expected_repetitions"] != 3
        or [pair["repetition"] for pair in pairs] != [1, 2, 3]
        or group["gpu_workers"] != 3
        or group["partitions"] != 12
        or group["policy"] != "token_balanced"
        or any(
            not pair["output_hashes_equal"] or not pair["processing_graph_equal"]
            for pair in pairs
        )
        or any(
            run["requested_chunk_width"] != 1
            or run["chunk_source_tokens"] != 2048
            or run["weight_format"] != "fp16"
            or run["execution"]["scheduling_mode"] != mode
            for pair in pairs
            for run, mode in (
                (pair["baseline"], "document_owned"),
                (pair["candidate"], "independent_chunks"),
            )
        )
    ):
        raise ValueError("Incomplete or incompatible execution-policy observations")

    output = source / "docs/report/generated/execution-policy"
    output.mkdir(parents=True, exist_ok=True)
    rows, savings, gaps, chunk_spans, merge_spans = [], [], [], [], []
    for pair in pairs:
        baseline = pair["baseline"]["complete_job_seconds"]
        candidate = pair["candidate"]["complete_job_seconds"]
        percent = 100 * (baseline - candidate) / baseline
        savings.append(percent)
        rows.append((
            pair["repetition"], f"{baseline:.2f}", f"{candidate:.2f}",
            f"{baseline - candidate:+.2f}", f"{percent:+.2f}",
        ))
        execution = pair["candidate"]["execution"]
        gaps.append(execution["chunk_to_merge_stage_gap_seconds"])
        for phase, spans in (("chunks", chunk_spans), ("merges", merge_spans)):
            stage = execution["stages"][phase]
            spans.append((stage["finish_ms"] - stage["launch_ms"]) / 1000)

    write_table(
        output, "execution-policy-pairs",
        ("Repetition", "Document-owned (s)", "Independent (s)",
         "Saved (s)", r"Saved (\%)"),
        rows, "rrrrr",
        "Three-GPU execution-policy comparison at $K=12$, scalar FP16 inference "
        "and token-balanced merge placement. Positive saving favors independent "
        "chunks. Every pair preserves identical final summary text.",
    )
    values = dict(
        ExecutionPolicyRuns=6,
        ExecutionPolicyPairs=len(pairs),
        ExecutionPolicySaving=f"{statistics.median(savings):.2f}",
        ExecutionPolicySavingMin=f"{min(savings):+.2f}",
        ExecutionPolicySavingMax=f"{max(savings):+.2f}",
    )
    for name, observed, digits in (
        ("ExecutionChunkSpan", chunk_spans, 1),
        ("ExecutionMergeSpan", merge_spans, 1),
        ("ExecutionStageGap", gaps, 3),
    ):
        values[name + "Min"] = f"{min(observed):.{digits}f}"
        values[name + "Max"] = f"{max(observed):.{digits}f}"

    (output / "values.tex").write_text(
        "\n".join(
            rf"\newcommand{{\{name}}}{{{value}}}" for name, value in values.items()
        ) + "\n"
    )


def write_observation_tables(source, data):
    """Derive paired statistics and report values from complete scalar observations."""
    output = source / "docs/report/generated/observations"
    output.mkdir(parents=True)
    rows = {
        (row["profile"], row["policy"], row["gpu_workers"], row["repetition"]): row
        for row in data["observations"]
    }
    profiles = ("low", "moderate", "high")
    policies = ("equal_count", "token_balanced")
    repetitions = data["repetitions"]

    def observations(profile, policy, workers, field):
        return [
            rows[profile, policy, workers, repetition][field]
            for repetition in repetitions
        ]

    times, scaling, quality, variation = [], [], [], []
    reductions = {}
    speedups = {}
    for profile in profiles:
        for workers in (1, 2, 3):
            equal_times, balanced_times = (
                observations(profile, policy, workers, "complete_job_seconds")
                for policy in policies
            )
            paired = [
                100 * (1 - balanced / equal_count)
                for equal_count, balanced in zip(equal_times, balanced_times)
            ]
            reductions[profile, workers] = paired
            times.append(
                (
                    profile.capitalize(),
                    workers,
                    f"{statistics.median(equal_times):.1f}",
                    f"{statistics.median(balanced_times):.1f}",
                    interval(paired, 1),
                )
            )

        for policy in policies:
            baseline = observations(profile, policy, 1, "complete_job_seconds")
            parallel = observations(profile, policy, 3, "complete_job_seconds")
            speedups[profile, policy] = [
                serial / distributed for serial, distributed in zip(baseline, parallel)
            ]
        rates = [
            statistics.median(observations(profile, policy, 3, "documents_per_second"))
            for policy in policies
        ]
        scaling.append(
            (
                profile.capitalize(),
                f"{rates[0]:.4f}",
                f"{rates[1]:.4f}",
                interval(speedups[profile, policies[0]], 2),
                interval(speedups[profile, policies[1]], 2),
            )
        )
        reference = rows[profile, "equal_count", 3, 1]
        quality.append(
            (
                profile.capitalize(),
                reference["chunk_calls"],
                reference["merge_calls"],
                f"{reference['rouge1_f1']:.5f}",
                f"{reference['rouge2_f1']:.5f}",
                f"{reference['rouge_l_f1']:.5f}",
            )
        )

    ranked = []
    for profile in profiles:
        for policy in policies:
            for workers in (1, 2, 3):
                durations = observations(
                    profile, policy, workers, "complete_job_seconds"
                )
                relative_range = (
                    100
                    * (max(durations) - min(durations))
                    / statistics.median(durations)
                )
                ranked.append((relative_range, profile, policy, workers, durations))
    for relative_range, profile, policy, workers, durations in sorted(
        ranked, reverse=True
    )[:3]:
        letter = "A" if policy == "equal_count" else "B"
        variation.append(
            (
                f"{profile.capitalize()}, {letter}, {workers} GPUs",
                *(f"{duration:.2f}" for duration in durations),
                f"{relative_range:.2f}",
            )
        )

    write_table(
        output,
        "observed-runtime",
        ("Workload", "GPUs", "A median (s)", "B median (s)", r"Paired saving (\%)"),
        times,
        "lrrrr",
        "Complete-job medians over three repetitions. The paired saving is the median "
        "[minimum, maximum] of same-repetition A/B percentages. A is equal count and "
        "B is source-token balanced. Positive saving means B is faster.",
    )
    write_table(
        output,
        "observed-scaling",
        ("Workload", "A reports/s", "B reports/s", "$S_A(3)$", "$S_B(3)$"),
        scaling,
        "lrrrr",
        "Three-GPU throughput medians and paired speedup median [minimum, maximum]. "
        "Each speedup uses the same policy's one-GPU baseline in the same repetition.",
    )
    write_table(
        output,
        "observed-quality",
        ("Workload", "Chunks", "Merges", "ROUGE-1", "ROUGE-2", "ROUGE-L"),
        quality,
        "lrrrrr",
        "Logical calls per run and document-macro reference-overlap F1. Each workload "
        "has identical text across its 18 scalar runs. Repetitions do not add unique summaries.",
    )
    write_table(
        output,
        "observed-variation",
        ("Condition", "R1 (s)", "R2 (s)", "R3 (s)", r"Range (\%)"),
        variation,
        "lrrrr",
        "The three widest within-condition runtime ranges, divided by the condition median. "
        "This descriptive ranking does not identify contamination or justify exclusions.",
    )

    high_a = observations("high", "equal_count", 3, "complete_job_seconds")
    high_b = observations("high", "token_balanced", 3, "complete_job_seconds")
    high_effect = reductions["high", 3]
    all_speedups = [value for values in speedups.values() for value in values]
    values = dict(
        ObservedConditions=len(rows) // len(repetitions),
        ObservedRuns=len(rows),
        ObservedRepetitions=len(repetitions),
        ObservedDocuments=data["controls"]["documents_per_run"],
        ObservedDocumentExecutions=sum(
            row["document_count"] for row in data["observations"]
        ),
        RequiredOutputPairs=data["validation"]["required_output_preservation_pairs"],
        UniqueSummaries=data["validation"]["unique_summary_triples"],
        HighTimeA=f"{statistics.median(high_a):.1f}",
        HighTimeB=f"{statistics.median(high_b):.1f}",
        HighReduction=f"{statistics.median(high_effect):.1f}",
        HighReductionMin=f"{min(high_effect):.1f}",
        HighReductionMax=f"{max(high_effect):.1f}",
        HighRateA=f"{statistics.median(observations('high', 'equal_count', 3, 'documents_per_second')):.4f}",
        HighRateB=f"{statistics.median(observations('high', 'token_balanced', 3, 'documents_per_second')):.4f}",
        MinimumSpeedup=f"{min(all_speedups):.2f}",
        MaximumSpeedup=f"{max(all_speedups):.2f}",
    )
    for prefix, field, digits in (
        ("Outside", "outside_execution_seconds", 1),
        ("Initialization", "initialization_warmup_seconds", 1),
        ("Preparation", "corpus_preparation_seconds", 1),
        ("Assignment", "partition_assignment_ms", 2),
        ("MergeShare", "merge_generation_percent", 1),
    ):
        observed = [row[field] for row in data["observations"]]
        values[prefix + "Min"] = f"{min(observed):.{digits}f}"
        values[prefix + "Max"] = f"{max(observed):.{digits}f}"
        values[prefix + "Median"] = f"{statistics.median(observed):.{digits}f}"

    for policy, letter in zip(policies, ("A", "B")):
        tails = observations("high", policy, 3, "final_worker_only_seconds")
        ratios = observations("high", policy, 3, "task_max_to_median")
        drains = observations("high", policy, 3, "average_worker_drain_seconds")
        values["HighTail" + letter + "Min"] = f"{min(tails):.1f}"
        values["HighTail" + letter + "Max"] = f"{max(tails):.1f}"
        values["HighRatio" + letter + "Min"] = f"{min(ratios):.2f}"
        values["HighRatio" + letter + "Max"] = f"{max(ratios):.2f}"
        values["HighDrain" + letter] = f"{statistics.median(drains):.1f}"

    (output / "values.tex").write_text(
        "\n".join(
            rf"\newcommand{{\{name}}}{{{value}}}" for name, value in values.items()
        )
        + "\n"
    )


def write_study_tables(source, data):
    """Derive selected full-study comparisons without assigning a post-hoc quality margin."""
    output = source / "docs/report/generated/study"
    output.mkdir(parents=True)
    rows = data["observations"]
    indexed = {(row["condition_id"], row["repetition"]): row for row in rows}

    def selected(condition, field):
        return [indexed[condition, repetition][field] for repetition in (1, 2, 3)]

    def policy_effect(condition_a, condition_b):
        return [
            100 * (1 - b / a)
            for a, b in zip(
                selected(condition_a, "complete_job_seconds"),
                selected(condition_b, "complete_job_seconds"),
            )
        ]

    partition_rows = []
    for partitions, suffix in ((3, "kp"), (12, "b1")):
        a, b = f"high-a-p3-{suffix}", f"high-b-p3-{suffix}"
        partition_rows.append(
            (
                partitions,
                f"{statistics.median(selected(a, 'complete_job_seconds')):.1f}",
                f"{statistics.median(selected(b, 'complete_job_seconds')):.1f}",
                interval(policy_effect(a, b), 1),
            )
        )
    write_table(
        output,
        "partition-control",
        ("Partitions", "A median (s)", "B median (s)", r"B saving (\%)"),
        partition_rows,
        "rrrr",
        "High variability on three GPUs, scalar chunks. Paired saving is median [minimum, maximum]. The K=12 controls were measured in the earlier scalar stage.",
    )

    batching_rows, internal_rows, quality_rows = [], [], []
    for profile in ("low", "high", "natural"):
        for policy, letter in (("equal_count", "a"), ("token_balanced", "b")):
            baseline, batched = (
                f"{profile}-{letter}-p3-b1",
                f"{profile}-{letter}-p3-bhigh",
            )
            before, after = (
                selected(baseline, "complete_job_seconds"),
                selected(batched, "complete_job_seconds"),
            )
            speedups = [a / b for a, b in zip(before, after)]
            batching_rows.append(
                (
                    profile.capitalize(),
                    letter.upper(),
                    f"{statistics.median(before):.1f}",
                    f"{statistics.median(after):.1f}",
                    interval(speedups, 2),
                    f"{statistics.median(selected(batched, 'documents_per_second')):.4f}",
                )
            )
            internal_rows.append(
                (
                    profile.capitalize(),
                    letter.upper(),
                    *(
                        f"{statistics.median(selected(batched, field)):.1f}"
                        for field in (
                            "mean_chunk_batch_width",
                            "full_chunk_batch_percent",
                            "padding_input_slot_percent",
                            "inactive_generation_slot_percent",
                            "merge_generation_percent",
                        )
                    ),
                )
            )
            quality = data["quality"][
                "natural" if profile == "natural" else "principal"
            ]
            pair = next(
                pair
                for pair in quality["comparisons"]
                if pair["baseline_run"] == f"r001-{baseline}"
                and pair["candidate_run"] == f"r001-{batched}"
            )
            quality_rows.append(
                (
                    profile.capitalize(),
                    letter.upper(),
                    pair["changed_documents"],
                    *(
                        f"{pair['f1_differences'][metric]['mean']:+.5f}"
                        for metric in ("rouge1", "rouge2", "rougeL")
                    ),
                )
            )
    write_table(
        output,
        "batching-runtime",
        (
            "Workload",
            "Policy",
            "Width 1 (s)",
            "Width 4 (s)",
            "Speedup",
            "Width 4 reports/s",
        ),
        batching_rows,
        "llrrrr",
        "Complete-job medians and same-repetition batching speedup median [minimum, maximum]. Generated text changes; these are measured timing gains without an established quality-preservation pass.",
    )
    write_table(
        output,
        "batching-work",
        (
            "Workload",
            "Policy",
            "Mean width",
            r"Full (\%)",
            r"Pad (\%)",
            r"EOS (\%)",
            r"Merge (\%)",
        ),
        internal_rows,
        "llrrrrr",
        "Median width-four diagnostics. Full is the fraction of physical chunk batches at width four. Pad counts padded input slots; EOS counts inactive generated slots. Merge is the share of summed generation time, not wall time.",
    )
    write_table(
        output,
        "batching-quality",
        (
            "Workload",
            "Policy",
            "Changed / 48",
            r"$\Delta$ ROUGE-1",
            r"$\Delta$ ROUGE-2",
            r"$\Delta$ ROUGE-L",
        ),
        quality_rows,
        "llrrrr",
        "Width four minus width one: changed final summaries and document-macro F1 differences. The same changes recur in all three repetitions; repetitions do not supply independent quality samples.",
    )

    review_rows = []
    for condition in data["review"][:9]:
        first = indexed[condition["condition_id"], 1]
        label = f"{first['profile'].capitalize()}, {'A' if first['policy'] == 'equal_count' else 'B'}, p={first['gpu_workers']}, K={first['partitions']}, width {first['chunk_width']}"
        review_rows.append(
            (
                label,
                *(f"{t:.1f}" for t in condition["runtimes"]),
                f"{condition['relative_range_percent']:.2f}",
            )
        )
    write_table(
        output,
        "study-variation",
        ("Condition", "R1 (s)", "R2 (s)", "R3 (s)", r"Range (\%)"),
        review_rows,
        "lrrrr",
        "Largest observed within-condition ranges, including the previous scalar review candidates. This descriptive ranking causes no exclusion or mandatory rerun. All 28 conditions remain in the saved CSV.",
    )

    natural_effects = {}
    for width, suffix in ((1, "b1"), (4, "bhigh")):
        effects = policy_effect(f"natural-a-p3-{suffix}", f"natural-b-p3-{suffix}")
        natural_effects[width] = effects
    all_width_effects = [
        p["speedup"]
        for effect in data["treatment_effects"]
        if effect["treatment"] == "chunk_width"
        for p in effect["pairs"]
    ]
    batch_rows = [r for r in rows if r["chunk_width"] == 4]
    statuses = [
        "pass" if pair["changed_documents"] == 0 else "inconclusive"
        for q in data["quality"].values()
        for pair in q["comparisons"]
    ]
    values = dict(
        StudyRuns=len(rows),
        StudyConditions=len(data["review"]),
        StudyDocumentExecutions=sum(r["document_count"] for r in rows),
        StudyQualityPairs=len(statuses),
        StudyIdenticalPairs=statuses.count("pass"),
        StudyChangedPairs=statuses.count("inconclusive"),
        StudyUniqueSummaries=data["unique_summary_triples"],
        BatchSpeedupMin=f"{min(all_width_effects):.2f}",
        BatchSpeedupMax=f"{max(all_width_effects):.2f}",
        BatchMemoryMax=f"{max(r['peak_device_memory_bytes'] for r in batch_rows) / 2**30:.2f}",
        BatchMeanWidthMin=f"{min(r['mean_chunk_batch_width'] for r in batch_rows):.2f}",
        BatchMeanWidthMax=f"{max(r['mean_chunk_batch_width'] for r in batch_rows):.2f}",
        NaturalScalarMin=f"{min(natural_effects[1]):.1f}",
        NaturalScalarMax=f"{max(natural_effects[1]):.1f}",
        NaturalBatchMin=f"{min(natural_effects[4]):.1f}",
        NaturalBatchMax=f"{max(natural_effects[4]):.1f}",
    )
    changed = [
        pair["changed_documents"]
        for quality in data["quality"].values()
        for pair in quality["comparisons"]
        if "-b1" in pair["baseline_run"] and "bhigh" in pair["candidate_run"]
    ]
    for profile in ("low", "high", "natural"):
        quality = data["quality"]["natural" if profile == "natural" else "principal"]
        pair = next(
            pair
            for pair in quality["comparisons"]
            if pair["baseline_run"] == f"r001-{profile}-a-p3-bhigh"
            and pair["candidate_run"] == f"r001-{profile}-b-p3-bhigh"
        )
        values["BatchPolicy" + profile.capitalize() + "Changes"] = pair[
            "changed_documents"
        ]
    values["ChangedSummaryMin"] = min(changed)
    values["ChangedSummaryMax"] = max(changed)
    values["KThreeAMedian"] = (
        f"{statistics.median(selected('high-a-p3-kp', 'complete_job_seconds')):.1f}"
    )
    values["SavedProbeCoverage"] = data["control_audit"]["run_linked_probe_coverage"]
    for repetition, word in ((1, "One"), (2, "Two"), (3, "Three")):
        example = indexed["high-a-p3-bhigh", repetition]
        values["HighBatchA" + word] = f"{example['complete_job_seconds']:.1f}"
        values["HighBatchGeneration" + word] = (
            f"{example['summed_generation_seconds']:.1f}"
        )
    values["HighBatchTailTwo"] = (
        f"{indexed['high-a-p3-bhigh', 2]['final_worker_only_seconds']:.1f}"
    )
    for name, field in (
        ("StudyOutside", "outside_execution_seconds"),
        ("BatchMergeShare", "merge_generation_percent"),
    ):
        selected_rows = batch_rows if name.startswith("Batch") else rows
        values[name + "Min"] = f"{min(r[field] for r in selected_rows):.1f}"
        values[name + "Max"] = f"{max(r[field] for r in selected_rows):.1f}"
    gaps = [
        p["start_time_gap_hours"]
        for effect in data["treatment_effects"]
        if effect["campaign"] == "principal"
        for p in effect["pairs"]
    ]
    values["SharedControlGapMin"] = f"{min(gaps):.1f}"
    values["SharedControlGapMax"] = f"{max(gaps):.1f}"
    (output / "values.tex").write_text(
        "\n".join(
            rf"\newcommand{{\{name}}}{{{value}}}" for name, value in values.items()
        )
        + "\n"
    )
