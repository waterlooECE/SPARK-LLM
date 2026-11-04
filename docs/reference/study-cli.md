# Study CLI reference

Run commands from the repository root. `./scripts/study --help` lists commands;
the optional menu prints the direct command it selects. Use the
[task guides](../../README.md#start-here) for procedures. The
[configuration inventory](../../configs/README.md) and
[identifier reference](execution.md#study-identifiers-and-result-storage) explain
preset names, prepared instances and result paths.

## Argument values

The [study catalog and selection](../guides/reproducing-experiments.md#choose-an-experiment)
page lists every shared name and explains how to select a prepared instance.
For an individual command's options, run, for example,
`./scripts/study resume --help`.

| Value in examples | What to supply | Example |
|---|---|---|
| `PRESET` | A shared experiment name for fresh preparation | `large-input-shape` |
| `INSTANCE` or `INSTANCE_ID` | The name chosen through [study selection](../guides/reproducing-experiments.md#select-a-prepared-or-existing-study) | `af` for the existing AF study |
| `RECIPE` | A name marked `saved recipe` by `studies`, for optional historical raw analysis | `principal` |
| `RUN_ID` | An exact planned run ID from the selected campaign's plan or failure status | `r001-af01-b-k3-b4` |
| `HOURS` | A positive finite number of hours | `16` or `0.5` |
| `WORKFLOW` | The checks to run: `analysis`, `reproduce`, `publication`, `prepare` or `run` | `prepare` |
| `PATH` | A filesystem path on the machine named by the command | `results/my-analysis` for a new local output |

| Command | Action | Execution context |
|---|---|---|
| `studies` | List presets, saved recipes and registered instances with their available actions | Local; no personal settings |
| `doctor [STUDY] --workflow WORKFLOW` | Check local prerequisites for `analysis`, `reproduce`, `publication`, `prepare` or `run` | Local checks only |
| `prepare PRESET` | Freeze a separate instance and install its inputs on the server | Local CPU freeze and server transfer |
| `plan INSTANCE` | Preview locally available frozen plans | Local; no SSH |
| `resume INSTANCE` | Start a detached execution controller | Local controller submits server/GPU work |
| `status INSTANCE` | Read saved progress | Local unless `--remote` is selected |
| `collect INSTANCE` | Bundle and verify a stopped study | Server snapshot and local transfer/verification |
| `analyze INSTANCE` | Export local evidence and assess declared output pairs | Local CPU analysis |
| `publication assets` / `publication build` / `publication check` | Generate or check the maintained publication | Local; independent of study selection |
| `reproduce RECIPE` | Optionally verify historical archives and repeat raw analysis | Local CPU analysis; no personal settings |

## Execution controls

`resume INSTANCE --analyze` runs analysis after verifying the controller's saved
checkpoints. Without `--analyze`, execution and collection still occur.

| Option | Meaning |
|---|---|
| `--max-hours HOURS` | Stop admitting new matched blocks after this window; finish and collect an active block |
| `--retry-run RUN_ID` | Retry a reviewed incomplete run; repeat for another reviewed run |
| `--foreground` | Follow the detached workflow in the terminal and return its final exit status |

Without a time limit, the queue runs until completion or an error. Finishing an
active block can exceed the admission window. Ordinary resume does not retry
incomplete attempts. Explicit retries retain earlier attempts and are marked
outside the original randomized position. See the
[runner procedure](../guides/experiment-runner.md#continue-after-a-reviewed-capacity-failure)
for reviewed deferrals.

The local computer must stay awake and connected. Closing the terminal or
pressing Ctrl-C while following progress leaves the detached workflow running.

## Continue and inspect an existing experiment

`status INSTANCE --watch` displays changed local states until the workflow stops.
`--remote` queries the server. A missing status file or a free local lock does
not prove that a remote job stopped; inspect remote status before recovery.
Follow [run and monitor](../guides/run-experiments.md).

`doctor` does not check GPU capacity, bookings or model cache readiness.
[Runtime validation](../guides/runtime.md#validate-hosts-and-the-existing-cluster)
and exact-shape preflights remain separate.

## Reproduce saved results

For normal figure regeneration, use `publication assets` with the tracked
compact inputs. The following raw-analysis command is optional.

`reproduce RECIPE` runs the recorded raw analysis and compares scientific outputs
with saved provenance. Follow
[optional historical raw reanalysis](../guides/reproduce-results.md#optional-historical-raw-reanalysis)
for required inputs, archive verification and outcome checks. The chunk-size
recipe also needs its saved deferral review and checksum-bound companions.

## Analyze collected results

`analyze INSTANCE` needs its registration and personal storage roots even though
it makes no server connection. It prints the selected source path; the
[storage reference](execution.md#study-identifiers-and-result-storage) gives its
output locations.

| Option | Evidence selection |
|---|---|
| `--source auto` (default) | Verify an available snapshot and compare frozen plans and retained attempt histories. Select the copy containing the other's unchanged history; choose the snapshot when equal. |
| `--source snapshot` | Verify and use the latest whole-study `evidence` snapshot |
| `--source working` | Use stopped local working campaigns, including controller checkpoints |

Automatic selection stops if plans differ or attempt histories conflict or
diverge. Inspect both copies before selecting an explicit source. It does not
merge or overwrite evidence. A corrupt snapshot fails verification rather than
causing an automatic fallback. Working campaigns cannot be analyzed while their
controller is running; an earlier verified snapshot can be analyzed separately.

Instance required-pair declarations come from the same selected source and must
match its frozen campaign. An explicit reviewed override uses
`--requirements CAMPAIGN=PATH`; repeat it for additional campaigns. Relative
override paths start at the repository root. Missing partners cannot pass
complete-set acceptance. Without a declaration, preservation remains unassessed.
See [figures and tables](../guides/result-exports.md) for outputs and checks.

## Prepare fresh measurements

`prepare PRESET` reads tracked `preparation_specs` for `af` and the `large-*`
presets in the [current catalog](../guides/reproducing-experiments.md#choose-an-experiment)
without historical raw archives. Follow
[study selection](../guides/reproducing-experiments.md#select-a-prepared-or-existing-study)
for commands addressing the new instance.

Historical presets instead reuse their original inputs from local campaigns or
verified archives; they do not adopt new workload sizes. Preparation registers the printed
instance name only after server installation succeeds.

The [configuration inventory](../../configs/README.md#where-to-change-a-setting)
defines personal path rebinding and configuration precedence. Follow
[session validation](../guides/run-experiments.md#validate-before-a-session)
after the CPU freeze.

The advanced form `freeze STUDY --campaign NAME --spec SERVER_PATH` reads an
absolute server path. The campaign must be registered and its destination new.
`connect`, `deploy`, `remote-setup` and `smoke` each take a study identifier.
`smoke` submits GPU work using the selected campaign's frozen source and requires
a three-GPU condition. Use the direct model-smoke procedure in the
[runtime guide](../guides/runtime.md#validate-hosts-and-the-existing-cluster) for
a one/two-GPU-only design.

## Build publication artifacts

Publication commands use the selected inputs independently of study selection.
Use [figure reproduction](../guides/reproduce-results.md#rebuild-publication-outputs)
for a separate asset copy, the
[asset update procedure](../guides/result-exports.md#regenerate-the-selected-publication-assets)
for maintained figures and the [report guide](../report/how-to.md#build-the-paper)
for PDF builds. The [presentation guide](../presentation/README.md) owns deck
updates. `--output` follows the path rules below.

## Quality and exit decisions

| Workflow exit status | Meaning |
|---|---|
| `0` | Processing finished without a failed or inconclusive declared quality decision; inspect whether quality was assessed |
| `1` | A workflow step or declared acceptance check failed |
| `3` | Processing finished, but declared output preservation is inconclusive |

A detached launch returning zero means the workflow started, not that execution
or analysis finished. Read final status and `workflow.json`. Scientific outputs
can match their saved hashes while preservation remains inconclusive. Do not
treat exit 3 as a quality pass. The direct summary validator also returns 2 for
argument errors; Make returns its own nonzero status for failed commands.

## Advanced paths and older commands

`--output PATH` selects a new directory for analysis, reproduction or CLI
publication builds. Inside the checkout, generated outputs must stay under
ignored `results/` or `tmp/`; a separate external directory is also accepted.
Existing outputs and retained inputs cannot be overwritten.

Global `--env-file PATH` and `--root PATH` come before the subcommand. They select
another trusted personal shell settings file or checkout, respectively.

Older Make experiment targets remain compatible. `STUDY=name` selects a shared
preset; `CAMPAIGN` selects a campaign. `STUDY_CAMPAIGNS` can override its order,
and `STUDY_DIRECTORY` / `STUDY_LOCAL_DIRECTORY` override directory names. A relative
`STUDY_DEFERRALS` resolves under the local study.

Without `STUDY`, legacy settings retain `REMOTE_STUDY`, `LOCAL_STUDY` and
`STUDY_MAX_HOURS`. Make `MAX_HOURS` overrides that limit. Captured controllers use
saved arguments or connection settings; they do not reread the personal settings
file. New CLI launches read `.env` and select experiments from the registry.
