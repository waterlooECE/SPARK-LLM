# Study CLI reference

Follow the [reproduction guide](reproducing-experiments.md) for the normal
sequence. Run these commands from the repository root:

```bash
./scripts/study --help
./scripts/study studies
```

Each command names its study. With no arguments, an interactive terminal opens
the optional menu, which shows a copyable direct command. Personal settings
belong in one ignored `.env`; shared presets belong in
[configs/studies.toml](../../configs/studies.toml).

## Execution controls

`resume STUDY --analyze` starts a detached controller and runs local analysis
after verifying its saved checkpoints. Use status to check both stages.

| Option | Use |
|---|---|
| `--max-hours HOURS` | Stop admitting new matched blocks after this window; finish and collect an active block |
| `--retry-run RUN_ID` | Retry a reviewed incomplete run; repeat the option for another reviewed run |
| `--analyze` | Export and run declared output checks after execution |
| `--foreground` | Follow the same detached workflow in the terminal |

Without `--max-hours`, the queue runs until completion or an error. The time
limit does not terminate an active matched block. Retried attempts retain earlier
attempts and are marked outside the original randomized position; use them only
after review. See the [runner procedure](experiment-runner.md#execute-and-resume)
for reviewed deferrals.

Keep the local computer awake and connected. Closing the terminal or pressing
Ctrl-C while following progress leaves the detached workflow running.

## Continue and inspect an existing experiment

```bash
./scripts/study status af --watch
./scripts/study status af --remote
./scripts/study doctor af --workflow run
```

Status is local unless `--remote` is supplied. `--watch` shows changed local
states until the workflow stops. A missing status file or a free local lock does
not establish that a remote job stopped; inspect remote status before restarting.

`doctor` checks local tools and inputs. It does not check GPU capacity, model
cache readiness or pool bookings. Complete the
[runtime checks](runtime.md#validate-hosts-and-the-existing-cluster) before GPU
work. Do not launch another controller for an active study.

## Reproduce saved results

```bash
./scripts/study doctor principal --workflow reproduce
./scripts/study reproduce principal
```

Restore the recipe's archives and their `.sha256` companions at the locations
listed in the [evidence index](../../evidence/README.md). The command verifies
checksums before extraction, runs the saved analysis and compares outputs with
recorded provenance. It neither downloads missing evidence nor starts inference.

Read the printed output directory and `workflow.json`. The chunk-size recipe
also requires its saved deferral-review directory and checksum-bound companions;
follow its [evidence procedure](../../evidence/chunk-size-benchmark/README.md#reproduce-the-analysis).

## Analyze collected results

```bash
./scripts/study analyze af
```

Use a stopped local campaign or a verified snapshot. Required comparison paths
come from the preset and must match its frozen plan. For an explicitly declared
override:

```bash
./scripts/study analyze af \
  --requirements natural-partition=path/to/required-pairs.json
```

Relative paths start at the repository root. Missing partners cannot pass
complete-set acceptance. Without declared requirements, full output preservation
remains unassessed. Follow the
[offline comparison procedure](instrumentation.md#offline-summary-comparison)
for detailed checks.

## Prepare fresh measurements

```bash
./scripts/study prepare large-input-shape
```

The [large-workload presets](reproducing-experiments.md#new-measurement-presets)
read tracked specifications and manifests through their `preparation_specs`
registry entries. Historical presets reuse their original inputs from local
campaigns or verified archives. They do not substitute the new workload sizes.

Preparation captures the current implementation, creates a dated frozen family
under `LOCAL_STUDIES_ROOT` and installs only its inputs on the server. It prints
the new identifier and plan/resume commands. Local registrations are stored under
ignored `results/study-instances/`. Existing campaigns remain unchanged.

Only `WORKER_PYTHON` and `MODEL_CACHE` rebind personal runtime paths. If policy C
rejects a changed cache or incompatible source, obtain a compatible reviewed
calibration and screen rather than overriding its checks.

Before using the printed resume command, complete runtime validation, exact-shape
GPU capacity checks and the actual-manifest CPU preparation preflight in the
[calibration guide](calibration.md). Preparation does not perform those checks.

For a new design rather than an existing preset, follow the
[campaign procedure](principal-campaign.md), then use the advanced form:

```bash
./scripts/study freeze STUDY --campaign NAME --spec SERVER_PATH
```

`SERVER_PATH` must be absolute. Freezing refuses an existing campaign directory.

## Build publication artifacts

Use Make for maintained assets and the PDF; see the
[paper guide](../report/how-to.md). To leave maintained files untouched:

```bash
./scripts/study publication assets
./scripts/study publication build
```

The printed new directories contain `assets/` or `report/build/report.pdf`, with
workflow receipts. These commands use the maintained publication inputs,
independently of study selection. They do not rebuild the presentation; follow
the [presentation procedure](../presentation/README.md#rebuild).

## Quality and exit decisions

Read `workflow.json` and the final status after processing:

| Exit status | Meaning |
|---|---|
| `0` | Requested work completed without a failed or inconclusive declared quality decision |
| `1` | A workflow step or declared acceptance check failed; inspect the logs |
| `3` | Processing completed, but declared output preservation is inconclusive |

A detached launch returning zero means the workflow started, not that execution
or analysis finished. Scientific-output reproduction and quality acceptance are
separate decisions. Do not suppress exit `3` as a quality pass or chain commands
with `&&` when an inconclusive outcome is expected.

## Advanced paths and older commands

| Option | Use |
|---|---|
| `--output PATH` | Choose a new directory for analysis, reproduction or CLI publication builds |
| `--env-file PATH` before the subcommand | Select a different personal settings file |
| `--root PATH` | Select another checkout |

Within the checkout, put generated outputs under ignored `results/` or `tmp/`.
An explicit external directory is also accepted. Existing outputs and retained
input directories cannot be overwritten.

Older Make experiment targets remain compatible. `STUDY=name` selects the shared
preset; `CAMPAIGN` selects one campaign. `STUDY_CAMPAIGNS` can override its ordered
list, and `STUDY_DIRECTORY` / `STUDY_LOCAL_DIRECTORY` can override directory names.
A relative `STUDY_DEFERRALS` resolves under the local study.

Without `STUDY`, legacy `.env` settings retain their `REMOTE_STUDY` /
`LOCAL_STUDY` selection and `STUDY_MAX_HOURS` limit. An explicit Make `MAX_HOURS`
overrides that limit. Do not remove a settings file referenced by a running
controller; use the direct CLI form for new work.
