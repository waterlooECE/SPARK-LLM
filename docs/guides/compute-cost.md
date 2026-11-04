# Compute-cost calibration screen

Use this procedure to fit and screen the scalar cost model before enabling
`estimated_compute` placement. For the agreed comparison, use the
[tracked preset](../../configs/experiments/large/README.md) and its exact target
screen. The [findings](../findings.md#estimated-compute-improves-task-balance-without-a-consistent-job-time-gain)
retain the separate historical results.

## Prepare separate calibration inputs

Use the existing calibration pool, which must already be disjoint from every
evaluation manifest. Split it before collecting measurements:

```bash
.venv/bin/python scripts/screen_compute_cost.py split \
  --manifest data/processed/workloads-development/calibration.json \
  --fit-documents 4 --seed 42 --output data/processed/compute-cost-split
```

Both subsets retain unchanged source records, pinned metadata and calibration
profiles. The split is seeded and records its parent manifest hash. Reserve at
least two documents per subset. If fitting documents contain no merge work,
prepare a new disjoint calibration selection before running comparisons; a
merge coefficient cannot be learned from chunk-only work.

Copy the complete shared base configuration to ignored `configs/local.toml` and
set its personal runtime paths; see [configuration roles](../../configs/README.md).
Then freeze a calibration campaign on the configured driver:

```bash
.venv/bin/python scripts/run_experiments.py freeze \
  --spec configs/experiments/compute-cost.example.toml \
  --output /absolute/shared/path/to/cost-campaign
.venv/bin/python scripts/run_experiments.py run /absolute/shared/path/to/cost-campaign
```

The example uses one allocated GPU, scalar chunks/merges and document-owned
execution for both subsets. It measures stage costs on the comparable GPU pool;
it does not validate distributed performance or replace three-GPU capacity
checks. Keep runtime, prompts, graph budgets, startup, queue/admission rules and
CPU threads fixed. Failed or contaminated runs remain retained by the runner.

For remote execution and collection, use the
[run procedure](run-experiments.md) and [collection](collect-results.md).
Calibration campaigns retain
their declared purpose and frozen order.

## Fit once, then evaluate

Pass only successful, nonexcluded **fit** result directories to `fit`:

```bash
.venv/bin/python scripts/screen_compute_cost.py fit \
  --runs /path/to/cost-campaign/attempts/r001-cost-fit/attempt-0001/result \
  --output results/compute-cost/model.json
```

Add the other valid fit repetitions to `--runs`. Fit costs are the mean scalar
`generate()` time per chunk call and per merge call. A source-token baseline uses
calibration generation time divided by calibration source tokens. Both are
frozen together, with source identities, run provenance, controls, saved software
and hardware signatures. Output paths must be new.

Evaluate that model on **validation** result directories and source-only
placement manifests:

```bash
.venv/bin/python scripts/screen_compute_cost.py screen \
  --model results/compute-cost/model.json \
  --validation-runs /path/to/cost-campaign/attempts/r001-cost-validation/attempt-0001/result \
  --targets data/processed/workloads-development/high.json \
  --partitions 12 --seed 42 --output results/compute-cost/screen.json
```

Add the other valid validation repetitions to `--validation-runs`. Raw traces,
quality inputs and saved source bytes are revalidated. Duplicate sessions,
failures, exclusions, source overlap, changed controls/software/hardware and
incorrect graph counts are rejected. Evaluation run timings cannot be used as
fit or validation input. Tensor batches are rejected because their shared timer
cannot be assigned to individual documents by this scalar estimator.

The report retains observed and predicted document generation work, residuals
and mean absolute errors for both proxies. Repetitions are reported as document-run
observations, with the distinct source count explicit. Validation does not refit
the model. Target costs use only source lengths and predetermined chunk/merge
counts under the fitted graph budget.

Candidate compute placement uses longest estimated cost first and the least
loaded partition, with deterministic ID/partition tie breaks. Reports include
A/B/candidate assignments, token totals and predicted partition demand. Group
comparison ignores partition labels. A different layout is not necessarily an
improvement, and predicted partition demand is not Spark makespan.

## Decide whether policy C is useful

Review held-out error differences, variation across documents/repetitions and
the size of layout/load changes. A negative screen is a valid stopping point.
Only useful evidence justifies enabling policy C and measuring a selected A/B/C
comparison. Do not infer job speedup from this report alone.

## Run policy C

Use `configs/experiments/estimated-compute.example.toml` as the campaign template.
Set its model, screen, calibration and evaluation paths to the saved artifacts.
The benchmark target and `K` must match a screened layout that differs from B;
all target sources must be disjoint from both calibration subsets. Freeze a new
campaign with the existing runner. Earlier A/B runs can be reused only when
source, inputs and all controls match the new comparison.

The runner copies both evidence files and embeds them in the resolved C
configuration under `compute_cost`. A/B conditions keep their existing controls.
All three policies share a randomized comparison block. C currently supports
only document-owned execution, scalar chunk/merge generation and no formation
wait, matching this estimator's calibration.

During the timed assignment phase, C checks the model hash, held-out screen,
source provenance and inference controls. It checks hashes of the calibrated
generation/token/trace implementation; placement and reporting code may change
without refitting an unchanged generation model. The complete calibration source
identity is still retained. Actual merge graphs must agree with the fitted graph
budget. Allocated GPU model, driver and memory must match calibration before
document inference begins.

Follow the [complete-job timing boundary](../reference/measurements.md#timing-and-acceptance)
for all policies, including loading embedded model/screen JSON. Recompute
source-derived cost calculation, sorting and greedy assignment within that boundary.
Saved assignments retain model/screen hashes, document
costs and predicted partition demand. Use `--expected-assignments` for measured
runs; replay is correctness-only. Development checks may use a smaller disjoint
manifest with the same controls; those runs do not establish benchmark results.

`metrics.json` records predicted versus observed scalar generation work per
document and partition. Model-validation and estimator overhead appear in the
assignment phase's component timings. Worker drain, native task time, complete
job time, generated tokens and quality retain their existing measurements.
Campaign reports preserve A/B contrasts and add matched A/C and B/C contrasts,
with explicit missing repetitions and processing-graph checks.
