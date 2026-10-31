# Principal and natural-workload campaigns

The [principal template](../../configs/experiments/principal.example.toml) covers
the proposal's length/scaling study, partition-count control and batching
interaction. The [natural template](../../configs/experiments/natural.example.toml)
repeats selected policy/batching contrasts on an unchanged sampled workload.
Both use the existing runner, inference backend and result tools.

## Calibrate before freezing

The templates use candidate `K_main=12`, higher chunk batch width two, source
chunk size 2,048 and document-owned execution. The base configuration must retain
FP16, warm startup, greedy generation, output cap 256 and merge width one.
Validate complete documents, actual width two and the longest scalar merge on
all three matching GPUs. Choose workload sizes, admission limits, `K_main` and
the common higher width from that calibration before freezing the benchmark.
Follow the [operating sequence](reproducing-experiments.md) for deployment,
manifests, runtime checks and capacity validation.

Edit an ignored local copy of each template for the calibrated settings and
paths. Paths resolve relative to the specification, so update them when moving
the copy. All width-one cells use the same calibrated `K_main`, except the
explicit `K=p=3` control. Update both higher-width policies together. The natural
manifest must use the same calibration-content exclusions as the matched
workloads; it has no target length variability or source quota.

## Study order and shared controls

| Stage | Conditions added | Repetitions | Runs added |
|---|---|---|---|
| `length-scaling` | Low/moderate/high variability × A/B × 1/2/3 GPUs, width one | 3 | 54 |
| `partition-control` | High variability × A/B, three GPUs, `K=3`, width one | 3 | 6 |
| `batching` | Low/high variability × A/B, three GPUs, higher width | 3 | 12 |
| Principal total | 24 distinct conditions | | 72 |
| Separate natural check | A/B × width one/higher width, three GPUs | 3 | 12 |

A means equal-count placement; B means token-balanced placement. Typed comparison
groups reuse the first stage's three-GPU scalar runs for batching and partition
contrasts. Those controls are submitted once. Strong scaling retains each
policy's own one-GPU baseline and identical partition membership across worker
counts. The natural check adds four conditions and 12 runs outside the principal
72; it does not reuse a different workload's measurements.

Each stage completes its repetitions before the next stage starts. Within every
stage and repetition, the seeded order shuffles matched blocks and A/B order
inside each block. Conditions are not run as all A followed by all B. Staging
deliberately separates the scalar and later treatments in time. Keep the
environment fixed and retain time gaps and variability when interpreting shared
controls. A change to code, environment or scientific controls requires a new
campaign and fresh relevant baselines.

## Freeze, inspect and run

On the driver, after preparing the calibrated local specification:

```bash
.venv/bin/python scripts/run_experiments.py freeze \
  --spec /absolute/path/to/principal.local.toml \
  --output /absolute/shared/path/to/study/principal
.venv/bin/python scripts/run_experiments.py commands /absolute/shared/path/to/study/principal
.venv/bin/python scripts/run_experiments.py run /absolute/shared/path/to/study/principal \
  --through-stage length-scaling
.venv/bin/python scripts/run_experiments.py report /absolute/shared/path/to/study/principal
.venv/bin/python scripts/run_experiments.py run /absolute/shared/path/to/study/principal \
  --through-stage partition-control
.venv/bin/python scripts/run_experiments.py report /absolute/shared/path/to/study/principal
.venv/bin/python scripts/run_experiments.py run /absolute/shared/path/to/study/principal \
  --through-stage batching
.venv/bin/python scripts/run_experiments.py report /absolute/shared/path/to/study/principal
```

`freeze` and `commands` use no GPUs. Inspect resolved controls, 72 run entries,
stage boundaries and expected assignments before launching. Placement is
recomputed and timed inside every job, then checked against the saved assignment.
The runner revalidates all earlier-stage results before advancing; failed,
excluded, unfinished or invalid evidence blocks the next stage. Use the
[explicit retry procedure](experiment-runner.md#execute-and-resume) to recover.
Completed runs are skipped on resume. Omitting `--through-stage` executes all
stages in order without a checkpoint. Reports retain per-stage state counts;
the whole campaign remains incomplete until all planned runs are accepted.

Freeze the calibrated natural specification into a separate new campaign and
use ordinary `run` and `report` commands. Its four conditions are randomized
together in each repetition. Do not interpret pending or development runs as
benchmark results.

After the jobs and samplers stop, preserve the study with
[result bundles](result-bundles.md) and generate
[validated tables and figures](result-exports.md). Optional policy C, chunk-size
and future quantization comparisons remain separate supporting studies.

## Verification

```bash
.venv/bin/python -m unittest tests.unit.test_principal_campaigns tests.unit.test_experiments -v
```

The checks freeze both templates without model loading, verify scope and shared
controls, preserve scaling assignments, and exercise randomized stages, resume,
explicit retry and rejection of invalid earlier-stage evidence. Real three-GPU
calibration and a small launcher check are still required before measured runs.
