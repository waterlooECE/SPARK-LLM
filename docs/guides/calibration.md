# Calibration evidence and run-cost estimates

Use complete-job pilots to choose candidate workload sizes and partition counts
before freezing measured comparisons. Use separate maximum-length diagnostics
to validate batch and merge memory. The tool reports evidence and gaps; it does
not select settings automatically or treat short synthetic inference as a job
runtime estimate.

## Maximum input/output capacity

On the server driver, select `run_config`, `frozen_source` and `driver_python`
using the [frozen-input procedure](runtime.md#select-frozen-inputs).
Follow the [booked-session procedure](run-experiments.md#validate-before-a-session)
for access and runtime checks before this GPU diagnostic:

```bash
PYTHONPATH="$frozen_source/src" "$driver_python" \
  "$frozen_source/scripts/submit_cluster.py" \
  --config "$run_config" scripts/check_batch_capacity.py \
  --config "$run_config" --widths 1 \
  --output /absolute/shared/path/to/new-capacity-check
```

The launcher and diagnostic each receive the same frozen configuration. Its
GPU count selects the intended allocation; do not reduce it to fit a different
pool. For a batched condition, extend the increasing width prefix through its
configured maximum, for example `--widths 1 2 4` at width four. Ordinary GPU
Python tasks reuse initialized replicas. Each allocated GPU processes full
configured chunks at every requested width, followed by the longest configured
merge at width one. Every width above one also processes a left-padded batch containing
one full chunk and half-length chunks. Padding can select a different attention
mask path, so equal-length rows alone do not establish padded-batch capacity.
The diagnostic forces the full output cap in every case.

Width four (`--widths 1 2 4`) can be tested after width-two evidence supports it.
The ordered ladder continues through 6/8/12/15/16/24/32. For example,
`--chunk-source-tokens 2048 --widths 1 2 4 6 8 12 15 16` checks up to sixteen
2,048-token source requests per tensor call, including padded batches. This is
32,768 nominal source tokens across the full batch; each row has its own prompt
and output allowance.
For a wider capacity probe, append `24 32` to that prefix. These are diagnostic
widths, not additions to the matched Study 9 benchmark. Version 5 records the
extended ladder; validation preserves the original ladders for versions 1–4.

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
Check the proof's recorded version and tested shapes before reuse. Older uniform
proofs do not establish padded-batch capacity. All required GPUs need compatible
proofs; a two-GPU check does not establish coverage of the three-GPU pool.
Revalidate after runtime or hardware changes.

## Check batch supply on CPU

Use a prepared campaign's local directory. Replace `my-7b-study` with the
instance directory printed by preparation:

```bash
.venv/bin/python scripts/check_batch_supply.py \
  --campaign results/experiments/my-7b-study/input-shape \
  --output results/7b-batch-supply.json
```

The default condition is `s2048-b1`; `--condition` selects another frozen
condition ID. The default candidate widths are 15/16/24/32; `--widths` accepts
an increasing list. The pinned tokenizer must already be cached in
`data/huggingface`, or select its local cache with `--cache-dir`.

The screen checks input hashes and replays production FIFO dispatch from saved
source counts, preserving manifest order and partition boundaries. It writes
batch-width histograms and mean occupancy without changing campaign files.
It does not retokenize the source text or measure padding, GPU memory,
throughput or quality. Use a new output path on each invocation.

## Check saved GPU identities

Run the offline check on a stopped campaign copy and its declared output pairs:

```bash
.venv/bin/python scripts/check_gpu_identity.py \
  --campaign results/analysis-copy/campaign \
  --requirements results/analysis-copy/required-pairs.json \
  --capacity-proof results/copied-capacity-proof \
  --output results/gpu-identity-review.json
```

The checker resolves accepted attempts automatically, verifies their frozen
configurations and saved source, and compares host/physical-GPU UUID mappings.
It reports available and missing partners; incomplete coverage cannot pass the
complete check. A one/two-GPU allocation may use a proven subset of the larger
pool. Repeat `--capacity-proof` for separately recorded proofs.

Physical identity and strict capacity compatibility are separate outcomes.
Matching UUIDs do not establish software compatibility. Missing padded cases,
changed model controls or different saved package/lockfile hashes leave capacity
reuse unproven. The tool does not waive those differences or change historical
acceptance. A successful saved-record check does not establish current availability.

For individual records, `--run RESULT_DIR` and
`--matched-run LEFT_RESULT_DIR RIGHT_RESULT_DIR` select explicit pools. A saved
prelaunch check uses `--prelaunch-config`, `--prelaunch-worker-pool` and
`--prelaunch-source` together. Its pool file must contain actual UUID-bearing
allocation and loaded-replica records; a host-only idle checkpoint is insufficient.
Neither mode contacts workers or starts inference.

## Inspect complete-job pilots

Use a calibration-purpose campaign on disjoint calibration inputs. Keep its
controls compatible with the conditions being screened. A single pilot supports
selection and cost inspection, not a repeated benchmark or quality-equivalence
claim. Inspect actual occupancy as well as capacity.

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

Inspect missing-condition and capacity coverage in the generated report before
using its cost estimate. The [matching rules](../reference/measurements.md#calibration-cost-estimates)
define which pilots can support each condition; leave uncovered costs unknown.

Use that reference for GPU-hours, reserves and launcher overhead. These are
planning estimates, not campaign-readiness decisions.
