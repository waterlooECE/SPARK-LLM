# Advanced campaign operations

Use the [study workflow](reproducing-experiments.md) for the agreed presets.
This page documents lower-level freezing, preflight and recovery operations.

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
tokenization and merge planning without Spark or inference:

```bash
PYTHONPATH=src .venv/bin/python scripts/preflight_preparation.py \
  --config configs/local.toml \
  --manifest configs/workloads/af/af01.json \
  --output results/preflight/af01.json
```

Use the intended run configuration and locally cached dataset/tokenizer. The
command disables GPU visibility and network downloads. Run each workload in a
fresh process and use a new receipt path; existing receipts are never replaced.
The default checks policies A/B at K=3, 12 and 48. `--partitions` changes those
counts without changing any saved configuration or manifest.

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

Each attempt gets a new directory with its command, driver log and status.
The runner executes saved source and rechecks accepted work against frozen inputs.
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

Earlier attempts and logs remain intact. Retries retain the original condition
and repetition identity and are explicitly marked as occurring outside the
original randomized position. An explicit retry rechecks previously successful
attempts and can replace one whose saved evidence is now invalid. Ctrl-C terminates the owned launcher process
group and records interruption; a hard-killed runner leaves an identifiable
unfinished attempt. The launcher preflight still prevents starting a new job
while an old Spark application remains active.

For the checkpoint controller, use
`./scripts/study resume af --retry-run RUN_ID` after reviewing that run's
incomplete attempt, or pass the same option to `scripts/run_study.py`. The
controller checks the idle pool before a retry and preserves every earlier
attempt when collecting the new outcome. Its receipts include the retry's
attempt number. Ordinary resumes do not retry incomplete work.

### Limit a sequential session

The [study CLI](study-cli.md#continue-and-inspect-an-existing-experiment) exposes
the same controller with explicit study selection:

```bash
./scripts/study plan af
./scripts/study resume af --max-hours 16 --analyze
```

The detached controller collects and verifies each result before the next job.
`--analyze` runs local analysis after the controller stops; missing evidence
remains explicit. Omit `--max-hours` for no admission window.

The time limit stops admission of new matched policy blocks. It finishes the
active block and collection before recording `time_budget_reached`, so it can
exceed the requested hours. Allow for the longest block within the booking.
Resuming follows the same frozen order and skips verified work. It does not
retry incomplete attempts automatically.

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
