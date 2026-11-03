# Calibration evidence and run-cost estimates

Use complete-job pilots to choose candidate workload sizes and partition counts
before freezing measured comparisons. Use separate maximum-length diagnostics
to validate batch and merge memory. The tool reports evidence and gaps; it does
not select settings automatically or treat short synthetic inference as a job
runtime estimate.

## Maximum input/output capacity

On the configured driver, using the existing authorized cluster:

```bash
.venv/bin/python scripts/submit_cluster.py \
  --config configs/local-two-gpu.toml scripts/check_batch_capacity.py \
  --config configs/local-two-gpu.toml --widths 1 2 \
  --output /absolute/shared/path/to/new-capacity-check
```

The launcher and diagnostic each receive their configuration. Ordinary GPU
Python tasks reuse initialized replicas. Every allocated GPU processes full
configured chunks at widths one and two, then the longest configured merge at
width one. Every width above one also processes a left-padded batch containing
one full chunk and half-length chunks. Padding can select a different attention
mask path, so equal-length rows alone do not establish padded-batch capacity.
The diagnostic forces the full output cap in every case.

Width four (`--widths 1 2 4`) can be tested after width-two evidence supports it.
The ordered ladder also supports widths six, eight and sixteen. For example,
`--chunk-source-tokens 2000 --widths 1 2 4 6 8 16` checks up to sixteen
2,000-token source requests per tensor call, including padded batches. This is
32,000 nominal source tokens across the full batch; each row has its own prompt
and output allowance.

Use `--widths 1` when only scalar capacity is being checked. That proof covers
width one and the longest merge; it does not establish width-two capacity.
Errors/OOMs fail the diagnostic without a retry or reduction of widths and limits.
For chunk-size comparisons, `--chunk-source-tokens` checks another source limit
without changing the base file. Each invocation saves its resolved limit; see
[chunk size and batching](chunk-size-batching.md).

`capacity.json` records model/host/PID/GPU identity, exact formatted input counts,
actual tensor widths, output counts, generation timers and allocated/reserved
memory peaks. Its directory retains the imported package source and hashes;
dependency-file snapshots are saved only when available to the launched script.
A package-only snapshot does not establish lockfile equality. The diagnostic is
labeled synthetic capacity work. Forced-cap outputs are not natural summaries
or quality/job-time evidence.
Per-worker progress under `workers/` retains completed cases and the failing
shape when a later case fails. A failed invocation is not a successful proof.
Version-two proofs include padded batches. Historical version-one proofs remain
valid for the uniform shapes they tested; the evidence report lists missing
padded-batch host coverage separately.
All configured GPUs need compatible capacity proofs before a complete pool is
considered covered. Host coverage is historical evidence; revalidate after
runtime/hardware changes. A two-GPU diagnostic does not establish three-GPU
capacity.

## Inspect complete-job pilots

The [batching-calibration template](../../configs/experiments/batching-calibration.example.toml)
runs A/B at widths one, two and four on three GPUs, with one seeded randomized
repetition for screening. Use it only after compatible capacity checks cover
those widths on every selected GPU. It retains fixed source/merge controls and
reuses scalar cells in the two declared batching comparisons. Freeze and run it
through the [experiment runner](experiment-runner.md).

These pilots help select a candidate higher width; they are not the repeated
principal study. With the initial eight-report calibration set and 12 partitions,
nonempty partitions contain single reports, so cross-document supply is not
representative of the larger evaluation workload. Keep actual batch occupancy,
generated work, quality differences and timing variation visible when choosing
settings. One pilot per condition does not establish a repeatable speedup or
equivalent summary quality.

Run small complete documents through the existing pipeline or a calibration
campaign. Preserve raw traces, outputs, quality, failed attempts and exact
configuration/source snapshots. Then create a read-only evidence report:

```bash
.venv/bin/python scripts/calibration_report.py \
  --runs /path/to/pilot-A/result /path/to/pilot-B/result \
  --capacity /path/to/capacity-check \
  --campaign /path/to/prospective-frozen-campaign \
  --reserve-fraction 0.2 --output /path/to/new-calibration-report.json
```

The campaign and capacity arguments are optional. Reports reject incomplete,
failed, excluded, duplicated or corrupted run evidence. Validation checks graph
and token coverage and source/reference/summary checksums, as well as saved
package bytes and quality inputs.

For accepted pilots, the report includes complete-job time and startup phases.
Batch records show actual widths, partial batches and per-host full-width
observations. GPU memory/activity and generated work are reported alongside
ROUGE-L. These occupancy measurements are
separate from maximum-capacity checks.

## Budget matching and scope

A condition receives an estimate only from complete-job pilots with the exact
same input manifest, resolved controls, package source and lockfile hashes.
Changing corpus size, `p`, `K`, policy, batching, scheduling, startup/cache policy
or implementation leaves it uncovered. No single-chunk extrapolation or
assumed scaling factor fills the gap. Obtain a representative complete-job pilot
for each uncovered condition before treating its cost as known.

Per-condition estimates include observed median/range and sample count, planned
run count, complete-job seconds and `sum(p*T)/3600` GPU-hours. Initialization and
warmup are already in `T` and are not added twice. For runner attempts, the
recorded launcher time also supports an explicit submission/shutdown/analysis
allowance. The declared reserve fraction applies to nominal reservation time;
it is a planning allowance, not measured GPU busy time or a promise that it
covers all failures. When launcher overhead was not recorded, reservation cost
stays unknown.

Totals describe the complete frozen run list, not only remaining runs. Missing
pilots are listed, the known partial total is labeled, and `budget_complete`
stays false. These totals do not silently include extra calibration/capacity
work or unplanned confirmation repeats. Budget those separately.
Capacity coverage is independent of timing coverage and checks compatible
model/backend/tokenizer-related settings, output/context limits and source.

Freeze scientific settings only after reviewing workload supply, occupancy,
capacity on required GPUs, complete-job cost/variation and quality. The report
supplies evidence without declaring the full experiment campaign ready or
turning development pilots into performance conclusions.

## Verification

Unit checks cover exact-match budget keys, source/lock differences, startup
accounting, explicit reserves, unknown overhead and incomplete maximum-capacity
proofs. Validate the real capacity diagnostic on available GPUs and reproduce
evidence reports offline. Main three-GPU calibration remains pending whenever
one of the required GPUs is not covered.
