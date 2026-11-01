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
  --output data/processed/workload-size-family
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
supporting comparison uses three GPUs.

Reduced weak-scaling groups use `kind = "weak_scaling"`. Each policy has a
one-GPU baseline and one or two larger worker counts, with document count
proportional to workers and constant `K/p`. For example, document counts 16/32/48
and partition counts 4/8/12 give equal document demand and partitions per worker
at `p=1,2,3`.

The group uses one workload family. Inference/execution controls stay fixed
apart from `p`, `K` and policy; actual source tokens per worker are reported and
may differ within the declared family tolerances. Freezing rejects missing
policy partners or one-GPU baselines, mixed families and changed controls.
Comparison groups can share A/B observations when their complete conditions match.

## Shared campaign specification

The [workload-scaling specification](../../configs/experiments/workload-scaling.example.toml)
contains both comparisons with scalar FP16 inference and 2,048-source-token
chunks. Its sizes are candidates to confirm against calibration before measured
execution.

| Comparison | Documents per run | GPUs | Partitions |
|---|---|---|---|
| Workload-size sweep | 16, 32, 48 | 3 | 12 |
| Reduced weak scaling | 16, 32, 48 | 1, 2, 3 respectively | 4, 8, 12 respectively |

Each point includes equal-count and token-balanced placement. The two groups
share the 48-report, three-GPU conditions, giving ten distinct conditions and
30 runs at three repetitions. The runner randomizes paired conditions within
each repetition. Reports keep the investigations separate.

Copy the template to an ignored local specification:

```bash
cp configs/experiments/workload-scaling.example.toml \
  configs/experiments/workload-scaling.local.toml
```

Set its base configuration and calibration-manifest path for the prepared
inputs. The default family paths match the selection command above. Keep the
primary FP16 prompts and generation settings, with warmup and document admission
controls unchanged. Changing the candidate sizes requires consistent updates to
the family and named conditions before freezing.

Freeze a new campaign and inspect its commands without submitting jobs:

```bash
.venv/bin/python scripts/run_experiments.py freeze \
  --spec configs/experiments/workload-scaling.local.toml \
  --output results/workload-scaling
.venv/bin/python scripts/run_experiments.py commands results/workload-scaling
```

Do not append these conditions to the active principal campaign. Follow the
[runner guide](experiment-runner.md) for GPU execution after calibration and
collection to a stopped local copy. The size sweep can report net savings at
each tested size without observing a break-even crossing. Common preparation
costs remain charged to both policies.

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
phase measurements are not a sequential wall-time breakdown. ROUGE-L measures
reference overlap and does not establish factual accuracy.

Unit tests check source preservation and calibration separation, with validation
of workload distributions, membership and typed comparison groups. Reporting
tests check policy-specific weak-scaling baselines and partial repetitions, and
ensure planning costs are counted once.

Corpus replay verifies selected family members without GPU time. Measured
comparisons require the configured cluster and complete campaign execution.
