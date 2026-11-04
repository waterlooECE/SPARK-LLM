# Advanced campaign operations

Use [experiment preparation](prepare-experiment.md) and
[run and monitor](run-experiments.md) for the agreed presets.
This page documents lower-level freezing, preflight and recovery operations.

The [execution reference](../reference/execution.md) defines campaign order,
execution policies and batching controls.

## Freeze a campaign

Install the [pinned environment](install.md) and prepare workload manifests using the
[data preparation commands](data-preparation.md):

```bash
.venv/bin/python scripts/run_experiments.py freeze \
  --spec configs/experiments/calibration.example.toml \
  --output /absolute/shared/path/to/new-campaign
```

The example is a small calibration campaign for two configured workers. Paths
are relative to the specification's directory.

Use the [specification contract](../reference/execution.md#campaign-specifications)
for supported fields, calibration separation and run-order semantics. For an
agreed study, select its tracked preset instead of editing an example template.
Freezing is CPU-only and does not certify capacity or actual-input preparation.

Inspect commands without running them:

```bash
.venv/bin/python scripts/run_experiments.py commands /absolute/path/to/campaign
```

## CPU preparation preflight

Before submitting a larger workload, run its real source verification,
tokenization and merge planning without Spark or inference. On the server
driver, follow the [frozen-input procedure](runtime.md#select-frozen-inputs).
From the same condition
in `plan.json`, use its `manifest` path relative to the campaign and its
`partitions` value (12 in this example):

```bash
run_manifest="$campaign/inputs/workloads/MANIFEST_SHA256.json"
partition_count=12
PYTHONPATH="$frozen_source/src" "$driver_python" \
  "$frozen_source/scripts/preflight_preparation.py" \
  --config "$run_config" --manifest "$run_manifest" \
  --partitions "$partition_count" \
  --output /absolute/shared/path/to/new-preparation.json
```

Replace `MANIFEST_SHA256.json` with the exact filename from the selected
condition. Use the locally cached dataset/tokenizer specified by its frozen
configuration. The command disables GPU visibility and network downloads.
Run each workload in a fresh process and use a new receipt path; existing
receipts are never replaced.
The check evaluates policies A/B. Without `--partitions`, it uses K=3, 12 and 48;
the explicit value above checks the selected condition's partition count instead.
Additional declared counts can be passed together without changing any saved
configuration or manifest.

The receipt records preparation timings, process peak RSS, graph coverage and
actual serialized tokenized payload sizes, including each partition's keyed
documents. It verifies source/reference hashes and retains input/source hashes.
Peak RSS includes tokenizer loading and serialization, but excludes GPU model
memory. Serialized object sizes exclude Spark framing, closures and wire traffic.
These checks do not establish GPU capacity or distributed runtime.

## Calibration and cost evidence

Use [calibration checks](calibration.md) to inspect complete-job pilots, maximum
capacity on each GPU and exact-match cost estimates before committing measured
run settings. Timing and capacity coverage are reported separately.

## Execute and resume

Complete the [session preflights](run-experiments.md#validate-before-a-session),
then run on the configured driver using the shared output filesystem:

```bash
.venv/bin/python scripts/run_experiments.py run /absolute/path/to/campaign
```

The runner launches the saved source using the pinned driver environment and
checks accepted work against frozen inputs. See the
[execution contract](../reference/execution.md#spark-placement-and-model-reuse)
for allocation, model reuse and task validation.
Measured jobs recompute placement and use `--expected-assignments` to verify it;
`--assignments` is correctness-only replay. The
[measurement reference](../reference/measurements.md#timing-and-acceptance) defines
the clock and acceptance markers.

An execution error stops the current invocation and returns nonzero. Rerunning
`run` skips completed attempts and does not retry failed/excluded/interrupted
attempts automatically. To add new attempts for incomplete runs:

```bash
.venv/bin/python scripts/run_experiments.py run /absolute/path/to/campaign \
  --retry-incomplete
```

The [retry controls](../reference/study-cli.md#execution-controls) describe retained
attempts and ordering. This lower-level flag also rechecks previously successful
attempts and adds an attempt when their saved evidence is invalid.

In this direct-run interface, Ctrl-C terminates the owned launcher process group
and records interruption; a hard-killed runner leaves an identifiable unfinished
attempt. The launcher preflight still prevents starting a new application while
an old Spark application remains active.

For checkpoint-controller retries, use the
[reviewed retry procedure](run-experiments.md#investigate-interrupted-or-failed-work).

### Limit a sequential session

Use the [session run procedure](run-experiments.md#start-and-watch-the-controller)
to set an admission window and monitor execution. The
[CLI controls](../reference/study-cli.md#execution-controls) define `--max-hours`,
postprocessing and resume behavior.

### Continue after a reviewed capacity failure

The checkpoint controller accepts `--deferrals review.json` when a separate
review establishes that a failed condition cannot run with its frozen settings.
The review names the campaign and condition, explains the failure, and binds
supporting files to SHA-256 checksums:

```json
{
  "format_version": 1,
  "campaign_id": "<frozen campaign ID>",
  "conditions": [
    {"condition_id": "<condition ID>", "reason": "<observed failure reason>"}
  ],
  "evidence": [
    {"path": "evidence/capacity.tar.gz", "sha256": "<SHA-256>"}
  ]
}
```

Evidence paths are relative to the review and remain under its `evidence/`
directory. Each named condition must have a retained failed attempt. An
unfinished or invalid run requires investigation before deferral. Successful
repetitions remain accepted and are never deferred.

The study registry holds its reviewed deferral path. Use the same profile for
`plan` and `resume`; the controller captures and verifies the review separately
from campaign inputs. For an ad hoc controller invocation, `--deferrals PATH`
selects a different verified review. Each Spark application still uses its
frozen source, configuration and expected assignments. Other failures stop the
controller as usual.

Deferred runs retain their failed or pending states and all declared comparison
partners. They receive no fabricated attempt or substituted timing. After the
selected runs finish, the controller saves a verified checkpoint and reports
`study_incomplete`. It does not advance to a dependent stage or label the
campaign complete. The lower-level `--run-id` option requires the same review
and enforces the earlier-run checks; it is used by this controller.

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

Reports rebuild validated measurements and retain every attempt state.
Pending, failed, interrupted, excluded or invalid runs keep the campaign
incomplete. No failed value becomes zero and no missing baseline is substituted.
For table fields and interpretation, use the
[measurement reference](../reference/measurements.md).

For independent offline analysis, create a stopped
[result bundle](result-bundles.md) and use the [export procedure](result-exports.md).

## Supporting comparison groups

The [experiment plan](../proposal/experiment-plan.md) identifies the maintained
specifications. Typed comparison declarations are checked during freezing.
See [workload scaling](workload-sizes.md#shared-campaign-specification),
[sensitivity checks](sensitivity-analysis.md) and
[execution policy](independent-chunks.md#matched-comparison-and-offline-reporting)
for the corresponding procedures. Optional [size-by-width](chunk-size-batching.md)
and [NF4](quantization.md) studies use separate declarations.

For runner changes, follow the [testing guide](testing.md). A CPU freeze or unit
check does not establish distributed GPU execution.
