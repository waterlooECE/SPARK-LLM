# Reproducible experiment runner

The runner freezes experiment conditions and a randomized order of paired
repetitions. It submits jobs sequentially through the Spark launcher and combines
accepted results. Both document-owned and independent-chunk execution support
[tensor batching](tensor-batching.md), with merge width one. Intentional
batch-formation waits are unsupported.

## Freeze a campaign

Install the pinned driver environment and prepare workload manifests using the
[data preparation commands](data-preparation.md):

```bash
uv sync --frozen --extra data --extra evaluation
.venv/bin/python scripts/run_experiments.py freeze \
  --spec configs/experiments/calibration.example.toml \
  --output /absolute/shared/path/to/new-campaign
```

The example is a small calibration campaign for the two configured workers;
the core study has its own frozen specification. Each specification declares
a base configuration and purpose, with a repetition count, run-order seed and
set of conditions. Paths are relative to the specification's directory.

A condition identifies its workload manifest. It can override GPU count and
partition settings, including partition count, policy and scheduling mode.
Inference overrides include chunk width, source chunk limit
(`chunk_source_tokens`) and weight format (`weight_format`: `fp16` or `nf4`).
Calibration and evaluation sources remain disjoint. See the
[quantization guide](quantization.md).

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

Each attempt has a new directory for its request and command, driver log,
pipeline results and exit status. A zero exit status is followed by checks of
the acceptance and analysis markers. The runner also verifies the declared
purpose and inputs against the resolved configuration, partition assignment,
required work/resources and package hashes.

Metrics are rebuilt from raw artifacts and quality scores from accepted outputs;
saved measurements that differ are rejected. Complete-job time uses the
[instrumentation timing boundary](instrumentation.md). Launcher elapsed time is
saved separately because it also includes submission, shutdown and analysis.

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

For the checkpoint controller, use the existing study command with
`--retry-run RUN_ID` after reviewing that run's incomplete attempt. The
controller checks the idle pool before a retry and preserves every earlier
attempt when collecting the new outcome. Its receipts include the retry's
attempt number. Ordinary resumes do not retry incomplete work.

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
they do not assume equal output text or factual equivalence. Missing baseline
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

The [workload-scaling specification](../../configs/experiments/workload-scaling.example.toml)
packages the size sweep and reduced weak scaling in one campaign, sharing their
identical largest three-GPU conditions. See the
[preparation sequence](workload-sizes.md#shared-campaign-specification).

An [execution-policy comparison](independent-chunks.md#matched-comparison-and-offline-reporting)
pairs document-owned and independent-chunk conditions while preserving their
source and inference controls. Its report retains the global-stage and shuffle
differences, rather than attributing them only to load balancing.

## Verification

```bash
.venv/bin/python -m unittest discover -s tests/unit -v
```

Unit tests check paired randomization and independent seeds, with source/input
immutability and calibration/evaluation separation. They also verify reporting
after relocation and the rejection of unsupported treatments.

Execution tests cover sequential submission and resume, explicit retries and
interruption, as well as exclusions, partial campaigns and stage boundaries.
Scaling checks use policy-specific denominators. Before measured campaigns,
validate the real launcher with a small calibration campaign on available GPUs.
