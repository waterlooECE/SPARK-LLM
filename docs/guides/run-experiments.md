# Run, monitor and continue experiments

Begin with a [prepared study instance](prepare-experiment.md), or an existing
frozen study that you are responsible for continuing. You need its identifier,
your personal connection settings and enough server and local storage for the
planned work. Run `./scripts/study` commands from your local repository root;
the controller submits the frozen commands on the configured server driver.
For a controller hosted on that driver with automatic cloud backups, use
[server execution](server-controller.md) instead of keeping a laptop connected.

## Validate before a session

1. [Select the prepared or existing study](reproducing-experiments.md#select-a-prepared-or-existing-study),
   then check it locally:

   ```bash
   ./scripts/study doctor "$study" --workflow run
   ./scripts/study plan "$study"
   ```

   The doctor checks local tools and plans. If another computer has advanced a
   stopped study, [collect its results](collect-results.md) before reviewing the
   local plan. A local plan or status record alone does not establish remote state.

2. Reserve the pool through the [booking procedure](../cluster.md#booking-and-shared-cluster-rules).
   Use the existing Spark services. Complete the
   [host and real-model smoke checks](runtime.md#validate-hosts-and-the-existing-cluster)
   on the required workers. For a registered study, launch its model smoke locally:

   ```bash
   ./scripts/study smoke "$study"
   ```

   It must finish with `SHARED_CLUSTER_MODEL_SMOKE_OK`. This diagnostic uses GPUs
   and requires the booked idle pool. The study wrapper selects a three-GPU
   condition, which all current large presets contain. For a one/two-GPU-only
   design, use the runtime guide's direct model-smoke launcher with the intended
   frozen configuration and saved source instead.

3. Check compatible [exact-shape capacity evidence](calibration.md#maximum-inputoutput-capacity)
   for every required GPU, including padded batches and the longest merge.
   Run the [actual-manifest CPU preparation preflight](experiment-runner.md#cpu-preparation-preflight)
   with the intended frozen configuration and cached dataset/tokenizer on the
   driver. Keep its receipt in the study's control evidence.

   A successful freeze or a proof for another token limit does not satisfy these
   checks. Revalidate after a relevant runtime or hardware change. Use
   [GPU-identity checks](calibration.md#check-saved-gpu-identities) to assess saved
   proof compatibility; their offline result does not establish current availability.

## Start and watch the controller

1. Start execution after reviewing the plan and prerequisites:

   ```bash
   ./scripts/study resume "$study" --analyze
   ```

   The launch is detached; `--analyze` requests processing after execution and
   checkpoint verification. See the [execution controls](../reference/study-cli.md#execution-controls)
   for resume behavior and other options.

   If a GPU or the Spark pool is busy, the controller stays running in
   `waiting_for_pool` and checks again every 30 seconds. Status shows the next
   pending run and the latest host probes. Execution starts automatically when
   the pool is idle. Connection errors, changed workers and failed attempts
   still stop execution for review.

   To bound admission of new matched blocks, use a positive number of hours,
   for example `./scripts/study resume "$study" --analyze --max-hours 16`.
   An active block finishes and is collected before the controller stops, so the
   session can exceed that window. Allow for the longest block within the booking.

2. Keep the local computer awake and connected. Use status while it runs:

   ```bash
   ./scripts/study status "$study" --watch
   ```

   Closing the terminal or pressing Ctrl-C while watching leaves the detached
   workflow running. Computer sleep interrupts local control and transfers. The
   controller verifies each copied result before submitting the next run.

3. When status stops changing, read its final state and workflow outcome. A
   completed execution must have the intended accepted/planned counts. If
   analysis was requested, also inspect its printed directory and `workflow.json`.
   Interpret processing and quality outcomes using the
   [exit-status reference](../reference/study-cli.md#quality-and-exit-decisions).

## Investigate interrupted or failed work

Errors stop the queue. Use status and the saved logs before starting another
controller. Server-hosted [deferred uploads](server-controller.md#continue-during-cloud-outages)
keep cloud failures pending while disk space permits further jobs:

```bash
./scripts/study status "$study"
./scripts/study status "$study" --remote
```

The second command explicitly connects to inspect the server. A missing local
status file or a free local lock does not prove that a Spark application stopped.
Check unfinished attempts and remote execution before recovery. Leave an active
controller in control of collection and final analysis.
The [checkpoint validation reference](../reference/execution.md#checkpoint-validation)
explains reused validation receipts and the full audit at stage completion.

| Observation | Action |
|---|---|
| Transfer was interrupted | Resume the same study after checking remote state; the controller can finish collection without repeating an accepted GPU run. |
| A run failed or has an unfinished attempt | Inspect its `request.json`, `driver.log`, `status.json` and available result failure records. Ordinary resume does not retry it. |
| Capacity fails for frozen settings | Retain the failure. Follow the [reviewed deferral procedure](experiment-runner.md#continue-after-a-reviewed-capacity-failure), or prepare a separate design with new settings. |
| Frozen input or source checksum differs | Investigate the changed copy. Restore the original evidence or prepare a new campaign; do not replace a frozen file to make it pass. |
| Output preservation is inconclusive | Inspect the quality report and recorded comparisons. A small metric difference does not establish preservation. |

After reviewing an incomplete run and resolving the cause, request its retry:

```bash
printf 'Reviewed run ID: '
read -r run_id
```

Enter the exact run ID from the selected campaign's plan or failure status.
Then request its retry:

```bash
./scripts/study resume "$study" --retry-run "$run_id" --analyze
```

Repeat `--retry-run` for another reviewed run; the
[retry controls](../reference/study-cli.md#execution-controls) preserve earlier
attempts. Changing scientific settings or code instead requires
[a separate experiment](prepare-experiment.md#change-a-configuration-before-preparing).

Once execution has stopped, release the booking according to the cluster rules.
Continue with [collection and inspection](collect-results.md), or use
[figures and tables](result-exports.md) when the controller already holds the
verified checkpoints you need.
