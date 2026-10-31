# Reproducible experiment runner

The runner freezes explicit conditions, saves paired randomized repetitions,
submits them sequentially through the existing Spark launcher, and combines
accepted results. It supports document-owned and independent-chunk execution with
[actual tensor batching](tensor-batching.md) and merge width one. Batch-formation waits remain unsupported.

## Freeze a campaign

Install the pinned driver environment and prepare workload manifests using the
[data preparation commands](data-preparation.md):

```bash
uv sync --frozen --extra data --extra evaluation
.venv/bin/python scripts/run_experiments.py freeze \
  --spec configs/experiments/calibration.example.toml \
  --output /absolute/shared/path/to/new-campaign
```

The example defines a small calibration campaign for the two configured workers.
It is not a frozen definition of the core study. A campaign specification names
a base configuration, purpose, repetition count, run-order seed, and explicit
conditions. Each condition names a workload manifest and can override GPU count,
partition count, partitioning policy, scheduling mode, chunk width, and source
chunk limit (`chunk_source_tokens`), and weight format (`weight_format`, FP16/NF4).
NF4 requires the [pinned quantization environment](quantization.md). Paths in the
specification are relative to that specification's directory.

For policy C, provide top-level `compute_cost_model` and `compute_cost_screen`
paths and set the condition policy to `estimated_compute`. The runner retains
both artifacts and embeds them only in C configurations. See the
[compute-cost guide](compute-cost.md) for its scalar controls and compatibility
checks. A/B/C conditions with otherwise identical controls share paired blocks.

Purposes are `development_correctness`, `calibration`, and `benchmark`.
Calibration campaigns use calibration manifests. Benchmarks require at least
three repetitions, a `calibration_manifest`, and named predeclared
`exclusion_rules`. Calibration and evaluation source hashes must be disjoint.
Conditions must be distinct; repetitions express repeated measurements rather
than duplicate labels for the same condition.

Freezing reads manifest metadata only: it does not load a tokenizer/model,
download data, or submit jobs. It validates document IDs/counts, statistics and
dataset/tokenizer pins, resolves configurations, derives expected assignments
using the production partitioners, and copies the actual package, launcher
scripts and lockfile. Every executable/input file and the plan have SHA-256
checksums. Git commit and dirty-state metadata are retained when available;
source hashes identify the exact executable bytes even in a dirty checkout.

`plan.json` records the immutable order. Each repetition shuffles blocks of
conditions with the same workload, `p`, `K` and inference controls; A/B order is
also shuffled inside each block. The run-order seed does not change workload or
partitioning seeds. Reusing the same manifest, policy, seed and `K` across worker
counts produces one shared expected assignment. It never pins partitions to
particular GPUs; native Spark still chooses destinations.

An optional top-level `stage_order` lists ordered stage labels. In that case,
every condition supplies a `stage`, and each matched policy block must belong
to one stage. The runner randomizes blocks and policy order within each stage's
repetitions, then advances to the next stage. Without stages, the existing
whole-campaign randomization applies. The
[principal campaign](principal-campaign.md) uses stages to share scalar controls
across sequential studies without submitting them twice.

Inspect commands without running them:

```bash
.venv/bin/python scripts/run_experiments.py commands /absolute/path/to/campaign
```

## Calibration and cost evidence

Use [calibration checks](calibration.md) to inspect complete-job pilots, maximum
capacity on each GPU and exact-match cost estimates before committing measured
run settings. Timing and capacity coverage are reported separately.

## Execute and resume

On the configured driver, using the shared output filesystem and existing
authorized cluster:

```bash
.venv/bin/python scripts/run_experiments.py run /absolute/path/to/campaign
```

The runner launches the saved source copy using the current pinned driver
environment. The existing submission preflight checks the runtime, worker pool
and active applications. Each application retains allocation checks, model
identity/reuse checks, raw traces, completeness and quality validation. A
campaign lock rejects overlapping runner processes for that campaign.

Inside each timed job, source processing and placement are recomputed. The new
`--expected-assignments` pipeline option verifies membership against the frozen
assignment **after measuring sorting/assignment work**. It differs from the
older `--assignments` replay option, which skips placement computation. This
preserves balancing costs and fixed membership together.

Each attempt gets a new directory containing its request, command, driver log,
pipeline results and exit status. A zero process exit alone is insufficient:
the runner verifies acceptance and analysis markers, purpose, manifest, resolved
configuration, assignment, required work/resources and package hashes. It
rebuilds metrics from the raw artifacts and quality scores from accepted outputs,
rejecting saved measurements that do not match. Complete-job time keeps the
[instrumentation timing boundary](instrumentation.md); launcher elapsed time
also includes submission, shutdown and analysis, and is retained separately.

An execution error stops the current invocation and returns nonzero. Rerunning
`run` skips completed attempts and does not retry failed/excluded/interrupted
attempts automatically. To add new attempts for incomplete runs:

```bash
.venv/bin/python scripts/run_experiments.py run /absolute/path/to/campaign \
  --retry-incomplete
```

Earlier attempts and logs remain intact. Retries retain the original condition
and repetition identity and are explicitly marked as occurring outside the
original randomized position. An explicit retry rechecks previously successful
attempts and can replace one whose saved evidence is now invalid. Ctrl-C terminates the owned launcher process
group and records interruption; a hard-killed runner leaves an identifiable
unfinished attempt. The launcher preflight still prevents starting a new job
while an old Spark application remains active.

`--max-runs N` bounds one invocation while leaving the frozen order unchanged.
For staged campaigns, `--through-stage LABEL` runs only the prefix ending at
that stage. Before advancing, the runner requires valid successful latest
attempts for every earlier-stage run. Reports include state counts per stage.
Omitting this option executes all stages in order. The checkpoint does not
permit changes to a frozen campaign or require a separate approval step.
Changing code or scientific inputs requires freezing a new campaign; checksum
failures prevent accidental mixing of revisions within one campaign.

## Exclusions and reports

If a completed attempt meets a predeclared contamination rule, retain its
evidence and annotate it:

```bash
.venv/bin/python scripts/run_experiments.py exclude /absolute/path/to/campaign \
  --run-id r001-equal-count-p1 --attempt 1 --rule external_workload \
  --reason 'Describe observed activity and the path to its supporting evidence'
```

Rules must have been declared before execution. Exclusion does not delete or
alter measured results. The excluded attempt no longer supplies its repetition;
an explicit retry creates another attempt. Failed attempts remain failures
without needing an exclusion. The runner does not infer contamination from high
GPU utilization or automatically discard slow runs.

```bash
.venv/bin/python scripts/run_experiments.py report /absolute/path/to/campaign
```

Reports are rebuilt from saved artifacts without GPU work. `reports/summary.json`
and `reports/runs.csv` retain individual run values, all attempt states and
exclusion reasons, completed/expected repetitions, medians, ranges and sample
standard deviations. Pending, failed, unfinished, interrupted, excluded or invalid runs
keep the campaign incomplete.
An attempt without a final status is labeled unfinished, since it may still be
running or its controller may have been killed; the report does not infer which.

A/B contrasts use matched repetitions with the same workload and controls.
Strong-scaling speedup and efficiency use each policy's own one-GPU repetition,
with identical source manifest, partition assignment and merge graph. Different
workloads or `K` values are not combined into a strong-scaling series. Comparisons
retain generated-token counts, output-hash equality and ROUGE-L differences;
they do not assume equal output text or completed human review. Missing baseline
repetitions produce missing contrasts, rather than substituted denominators.

The campaign can be copied for offline reporting: frozen paths and result links
are relative. Historical request commands retain their original absolute paths
as provenance. Use [result bundles](result-bundles.md) to create and verify the
snapshot, then a compatible pinned Python environment to regenerate reports.

## Supporting comparison groups

Explicit `[[comparisons]]` declarations support workload-size sweeps, reduced weak
scaling, batching interactions, partition-count sensitivity and
[chunk-size/batching comparisons](chunk-size-batching.md), plus optional
[weight-format/batching comparisons](quantization.md). See [workload sizes](workload-sizes.md) for preparation,
control checks and report fields. See [sensitivity analysis](sensitivity-analysis.md)
for matched batching/partition declarations, actual batch occupancy and incomplete
repetition handling. All groups reuse the same retained-attempt protocol.

## Verification

```bash
.venv/bin/python -m unittest discover -s tests/unit -v
```

Unit checks cover paired randomization and independent seeds, immutable source
and inputs, relocation, calibration/evaluation separation, unsupported treatments,
sequential submission/resume, explicit retries, interruption, exclusions, partial
campaigns, stage boundaries and policy-specific scaling denominators. Validate the real launcher
with a small calibration campaign on available GPUs before measured campaigns.
