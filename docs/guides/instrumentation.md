# Inspect instrumentation and quality checks

Use the [study workflow](reproducing-experiments.md) to collect and analyze a
registered experiment. Use the procedures below for an individual run or a
separate offline assessment. Work on stopped, verified copies and write new
analysis outputs outside retained evidence.

## Configure and run

Instrumentation is enabled by the pipeline. Use the
[pipeline command](spark-execution.md#run) for a direct development run.
Its output directory must be new and shared with the workers.
`instrumentation.gpu_sample_interval_seconds` sets the device-wide sampling
interval. Keep it fixed across matched conditions.

Check `accepted.json`, `analysis-complete.json` and any failure records before
using a run. Raw worker events live under `raw/traces/`; native Spark logs remain
with the run. Do not change those files to repair an analysis failure.

## Timing and acceptance

See the [measurement reference](../reference/measurements.md#timing-and-acceptance)
for the complete-job clock and acceptance markers. Spark shutdown and offline
scoring are outside that clock. Historical runs retain the boundary recorded by
their saved implementation.

## Events and metrics

Use `metrics.json` together with the raw traces. The
[reference](../reference/measurements.md#events-and-metrics) defines throughput,
task counters and timing scopes. Nested spans and parallel counters cannot be
summed into job wall time.

## Host-memory checkpoints

New implementations write `host-memory.json` and worker checkpoint events.
These are process-lifetime RSS high-water marks, not isolated phase peaks.
See the [memory definitions](../reference/measurements.md#host-memory-checkpoints).
Older campaigns have no retroactively inferred memory measurements.

## Reproduce metrics and quality scores

Use a disposable working copy with its saved analysis implementation:

```bash
run=/absolute/path/to/working-copy/run
PYTHONPATH="$run/source/src" .venv/bin/python \
  "$run/source/scripts/analyze_run.py" "$run"
```

This rebuilds derived files from saved source/reference text and traces without
loading a model or downloading data. It rewrites derived analysis, so retain the
original bundle separately. On a failed run it may produce `failure-metrics.json`;
missing event logs or outputs remain unavailable.

## Offline summary comparison

Prepared studies include campaign-bound required-pair files. Use the file for
the same campaign, including partners that have not completed:

```bash
make quality CAMPAIGN_DIR=results/copied-study/principal \
  OUTPUT=results/quality-check \
  REQUIREMENTS=results/copied-study/checks/principal-required-pairs.json
```

Replace the example paths with the collected campaign and its declaration.
The output directory must be new. The command checks source/reference/summary
hashes and rejects active controllers or held runner locks. It writes
`quality-report.json`, per-document CSV and evaluator provenance without changing
the input campaign. The [metric definitions](../reference/measurements.md#reference-overlap-scores)
describe its ROUGE-1/2/L scores.

For a particular declared comparison, the lower-level validator also accepts
repeated `--compare BASELINE_RUN_ID CANDIDATE_RUN_ID` arguments. Partners must
have the same repetition and identical source/reference content.

### Check required output preservation

Inspect the JSON `acceptance` decision. Identical text passes relative output
preservation; changed text stays inconclusive. Missing or incompatible required
partners fail the check. Neither outcome establishes factual accuracy.

The direct validator returns 0 for pass, 1 for unsatisfied or invalid evidence,
3 for an inconclusive decision and 2 for argument errors. Make reports a nonzero
status for failures or inconclusive checks; use the JSON to distinguish them.
Analysis completion alone does not mean that a preservation requirement passed.

The output keeps the exact `requirements.json` bytes. To reproduce the saved
assessment with its own evaluator:

```bash
quality=results/quality-check
PYTHONPATH="$quality/source/src" .venv/bin/python \
  "$quality/source/scripts/validate_summaries.py" \
  --campaign results/copied-study/principal \
  --requirements "$quality/requirements.json" \
  --output results/quality-check-reproduced
```

### Declared checks for the frozen FP16 study

The earlier principal/natural declarations remain under
[configs/quality/study-fp16-20261031](../../configs/quality/study-fp16-20261031/).
Use those files only with their matching retained campaigns. Their
[provenance](../../configs/quality/study-fp16-20261031/provenance.json) records the
plan hashes. The [findings](../findings.md#quality-and-correctness) describe the
results; do not substitute these declarations for a new prepared instance.

## Supplemental ROUGE uncertainty

Use a stopped campaign and its completed quality export with declared pairs:

```bash
.venv/bin/python scripts/bootstrap_rouge.py \
  --campaign results/copied-study/principal \
  --quality results/quality-check \
  --output results/rouge-uncertainty
```

The command writes separate bootstrap results and provenance. It does not change
timing or acceptance records. Keep source-paired resampling separate from
job-time uncertainty and factual-quality claims. The
[method definition](../reference/measurements.md#supplemental-rouge-uncertainty)
records the resampling unit and default settings.
