# Compare the completed Nebula model cohorts locally

The [comparison protocol](../../configs/experiments/nebula/model-comparison.json)
binds the separate 1.5B and 7B 1,024-token cohorts. Both use the same ordered
500 reports, eleven input shapes, three timings, FP16/SDPA, K=12, two reports
in flight and scalar merges. The model names and pinned revisions differ;
all other frozen configuration fields must match within each input shape.
Source text, reference hashes, document order and source-token counts must
also match. The observed physical GPU must be the declared Nebula device.

This is local analysis. It reads copied files, creates a new
directory under `results/`, and makes no server connection, model download or
inference request. It does not change running controllers, frozen campaigns,
the report or the presentation.

## Prepare while 7B is running

Use the completed 1.5B copy and the frozen 7B preparation copy listed in the
[local results index](find-results.md#nebula-results-on-the-local-computer). For example:

```bash
small=results/experiments/nebula-input-shape-20261108T202128086231Z/snapshots/20261111T113943Z
large=results/experiments/nebula-input-shape-7b-20261108T202145290172Z/snapshots/20261111T113943Z

.venv/bin/python scripts/compare_nebula_models.py \
  --small-study "$small/runs" \
  --small-analysis "$small/checkpoints/analysis/workflow-20261109T011139742807Z-1114772" \
  --large-study "$large/runs" \
  --output results/nebula-model-comparison-preparation \
  --plots
```

The output directory must be new. The state is
`waiting_for_completed_7b_analysis`. Only the 33 completed 1.5B timings enter
the tables and preview. No partial 7B runs are read, no 7B measurements are
invented, and no cross-model ratio file is written at this stage. The preview
explicitly labels the missing completed 7B analysis.

## Use the completed 7B copy

The November 16 completed 7B snapshot is verified locally. For a later cohort,
audit and checksum-verify its copied results using
the existing [collection procedure](find-results.md). Use its completed workflow
analysis directory, which contains `input-shape-export/` and
`input-shape-quality/`. Repeat the command into another new output directory,
adding:

```text
--large-study PATH_TO_COMPLETED_7B_STUDY
--large-analysis PATH_TO_COMPLETED_7B_WORKFLOW_ANALYSIS
```

Replace the earlier `--large-study` argument rather than supplying it twice.
The tool verifies both analyses' provenance, frozen input hashes, 33 successful
accepted runs, all 45 required structural comparisons, each accepted receipt's
configuration, timing and GPU identity. An inconclusive output-preservation
decision remains inconclusive; it does not block completed processing. A partial,
unscored or structurally failed analysis is rejected before outputs are written.

The completed local comparison uses:

```bash
small=results/experiments/nebula-input-shape-20261108T202128086231Z/snapshots/20261111T113943Z
large=results/experiments/nebula-input-shape-7b-20261108T202145290172Z/snapshots/20261116T152433Z

.venv/bin/python scripts/compare_nebula_models.py \
  --small-study "$small/runs" \
  --small-analysis "$small/checkpoints/analysis/workflow-20261109T011139742807Z-1114772" \
  --large-study "$large/runs" \
  --large-analysis "$large/checkpoints/analysis/workflow-20261111T120221782301Z-1721363" \
  --output results/completed-nebula-model-comparison \
  --plots
```

The destination must be new. The [retained comparison](../../evidence/nebula-model-comparison/README.md)
contains all 66 accepted timings and matched final-call stopping screens.
The [evidence map](../report/evidence-map.md#matched-nebula-model-cohorts-e26)
shows how the 66 timings feed the completed three-model comparison. The
[current findings](../findings.md#experiment-9-across-15b-7b-and-14b) cover all
three models. The 7B model is slower
at every matched shape but gains more from short-input batching. Fewer final
cap hits and lower ROUGE-L do not establish a factual-quality ranking.

## Outputs and interpretation

| File | Contents |
|---|---|
| `comparison.json` | Preparation/comparison state, measured model labels, all timings, condition summaries, original input hashes, attempt states and unchanged quality verdicts. |
| `runs.csv` | Each model's timing, paired speedup, generated work, call counts, model loading, realized batching, padding, EOS-inactive slots, GPU memory/utilization and ROUGE-L. |
| `conditions.csv` | All three job times summarized by median/range/CV, paired speedup range, distinct summary sets and ROUGE-L range. |
| `driver-phases.csv` | Top-level driver phase durations and unattributed gaps for every accepted run. Nested preparation components are excluded from the additive total. |
| `quality-comparisons.csv` | Each model's original 45 output-comparison decisions and changed-document counts. |
| `cross-model-ratios.csv` | Only after both cohorts complete: 7B condition-median job time divided by the corresponding 1.5B median. |
| `comparison-preview.png`, `.svg` | Optional preview showing every timing for speedup, complete-job time, generated work and reserved memory. |
| `plot-provenance.json` | Preview input and rendering-source hashes. |

For model M, condition C and repetition R, paired speedup is
`T(M, 2048×1, R) / T(M, C, R)`. The 1.5B baseline is never reused for 7B.
Repetition numbers across the two models do not establish matched timing pairs:
the cohorts ran at different times. Cross-model ratios of medians are descriptive
and do not isolate parameter count, architecture or a causal model-size effect.

Complete-job time includes preparation, initialization and processing. Model-load
time is nested inside initialization, and summed generation work can overlap
other intervals. Keep these counters separate rather than adding them to the
top-level driver phases. Failed attempts remain in the attempt-state inventory;
their elapsed cost is excluded from successful-job timings.

`all_call_cap_hits` and `all_call_eos` count chunk and merge calls, including
intermediate outputs. To compare final summaries' stopping outcomes, run
`scripts/screen_summary_endings.py` separately on each completed local campaign
and compare its condition-level counts. That screen verifies repetition text
before deduplicating it. It fails if repetitions differ, requiring separate
output screening instead of silently treating them as independent samples.

ROUGE measures reference overlap. Text changes, cap hits and punctuation flags
do not establish factual accuracy or semantic equivalence. Three timings of
identical text are not three independent quality evaluations. Keep automated
source-consistency scores and their evaluator limits separate from a quality
acceptance decision. This one-GPU comparison supplies no additional multi-GPU
scaling or placement evidence.

The selected larger-model capacity checks and three 24-report calibration
pilots remain separate. The current selection is recorded by
`results/quality-review/nebula-followup-active.json`; the 32B preparation is
intentionally paused while the user-selected 14B screen proceeds. Compare
those pilots with the smaller models' matched 24-report calibration pilots,
rather than mixing them with these 500-report timings. The preparation tool
does not launch or add any experiment.

For the next semantic-quality comparison, use the separate
[blinded local review procedure](review-nebula-quality.md). It freezes a
source-length sample and rubric, exports accepted saved summaries with hidden
model/configuration labels, and leaves reviewer judgments blank. It does not
replace the original output-preservation verdicts.

For per-report mechanisms, use the separate
[local trace analysis](analyze-nebula-traces.md). It validates all saved call
events and batch membership, reconciles accepted counters, and describes report
latency, generated work and actual batching across source-length groups.
Overlapping report intervals remain separate from complete-job runtime.
