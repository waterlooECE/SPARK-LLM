# Workload-size and reduced weak-scaling support

These supporting experiments reuse the existing pipeline, partitioners, timing,
quality checks and runner. Candidate sizes are chosen from complete-job
calibration before measured campaigns are frozen. The tools select reports from
source metadata; inference outcomes never drive workload selection.

## Prepare comparable candidate sizes

Use a prepared low/moderate/high manifest as the reference distribution and the
separate calibration manifest from the same pinned corpus index:

```bash
.venv/bin/python scripts/prepare_data.py sizes \
  --index /absolute/path/to/corpus-index.json \
  --reference /absolute/path/to/high.json \
  --calibration /absolute/path/to/calibration.json \
  --sizes 16 32 48 --seed 42 \
  --output /absolute/path/to/new-size-family
```

The numbers illustrate the interface; choose sizes using calibration before
benchmarks. The output contains `n16.json`, `n32.json`, etc. Counts refer to
unchanged, distinct reports, with no duplicated content within a workload and
no overlap with calibration source content. Members may overlap between sizes;
they are not independent samples or necessarily nested subsets.

The selector samples the reference's empirical length quantiles by GAO/CRS source,
normalizes candidate targets to its observed mean and coefficient of variation,
then uses nearest real reports and the shared token-total repair algorithm.
Targets guide report selection; source documents and token counts are unchanged.
Source quotas use the reference GAO fraction, rounded to the nearest integer.
Actual composition and length statistics remain explicit.

The candidate must satisfy declared checks against the reference. Defaults are
2% relative mean-length error, 0.15 absolute CV error, and at most 0.25 times the
reference mean for each empirical 10/25/50/75/90th-percentile difference. These
are implementation defaults, not claims of statistical equivalence. Set
`--mean-tolerance`, `--cv-tolerance` and `--quantile-tolerance` before execution;
the chosen bounds are saved. Infeasible sizes fail rather than silently relaxing
bounds. Inspect candidates and choose larger sizes if necessary before freezing.

Every member carries a common hashed family definition, input/reference/
calibration hashes, selection seed, controls and document-membership hashes.
Runtime replay and campaign freezing verify membership and distribution checks.
Different content can still affect generation work and quality.

Verify multiple members together, including members with the same profile:

```bash
.venv/bin/python scripts/prepare_data.py verify --config configs/local.toml \
  --manifests /path/to/family/n16.json /path/to/family/n32.json \
  /path/to/family/n48.json /path/to/calibration.json
```

This reloads canonical reports and checks exact source/reference hashes and
pinned-tokenizer counts. Manifest filename stems must be distinct.

## Declare the comparison type

Conditions still specify explicit manifests, `gpu_workers`, `partitions` and
partitioning policy. Add a comparison declaration to the campaign specification:

```toml
[[comparisons]]
id = "size-overhead"
kind = "workload_size"
conditions = ["small-a", "small-b", "medium-a", "medium-b"]
```

Define the named conditions using the [runner specification](experiment-runner.md).
A workload-size group requires two or three sizes from the same validated family,
A/B on the exact same manifest at each size, and fixed worker count, partition
count, batching, scheduling and all other execution controls. The proposal's
supporting comparison uses three GPUs once available.

For reduced weak scaling, use `kind = "weak_scaling"`. Supply each policy at
one GPU and one or two larger worker counts, with document count proportional
to workers and constant `K/p`. For example, counts 16/32/48 and partitions 4/8/12
represent equal document demand and partition count per worker for `p=1,2,3`.
The group must use one family and fixed inference/execution controls apart from
`p`, `K` and policy. Actual source tokens per worker can differ within declared
family tolerances and are reported. Freeze rejects missing policy partners,
missing one-GPU baselines, mixed families or changed controls. A/B observations
can be shared by comparison groups when their complete conditions match.

## Interpret saved reports

The existing `run_experiments.py freeze`, `run` and `report` commands handle
these groups. `reports/summary.json` adds:

- `workload_size`: per-size, paired complete-job differences, generated-work and
  quality differences, sorting/assignment measurements and completed repetition
  counts. Net job time already includes overhead; planning costs are not
  subtracted a second time. Positive net differences favor token balancing only
  at the observed sizes. No universal threshold is interpolated or extrapolated.
- `weak_scaling`: each policy's own matched one-worker baseline, `Tp/T1`, weak
  time efficiency `T1/Tp`, per-worker source-token ratios, generated work and
  quality. Missing/failed/excluded repetitions stay incomplete. These groups are
  not strong-scaling series because workload and partition count change.

Use actual batch occupancy, call counts, worker tails, initialization and raw
Spark counters from each run when assessing differences. Nested and parallel
phase measurements are not a sequential wall-time breakdown. Human review
remains separate from automatic ROUGE-L scoring.

Unit checks cover source preservation, calibration separation, distribution and
membership validation, typed group constraints, policy-specific weak baselines,
partial repetitions and avoiding double-counted planning costs. Corpus replay
verifies generated members without using GPU time; measured comparisons still
require the configured cluster and complete campaign execution.
