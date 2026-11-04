# Run experiments and reproduce results

Use these steps from the repository root on your local machine. Experiment
commands use `./scripts/study`; Make handles local setup, checks and builds.
For options beyond this sequence, see the [CLI reference](study-cli.md).

## 1. Set up once

Install uv, then create the pinned environment:

```bash
make setup
make test
./scripts/study studies
```

To use the servers, create one personal settings file:

```bash
make init
```

Edit the ignored `.env`:

| Setting | Enter |
|---|---|
| `SERVER` | Your account on `ecetesla1.uwaterloo.ca` |
| `SSH_KEY` | Your private-key path, or leave empty for your usual SSH setup |
| `REMOTE_CODE` | A separate server directory for command-line tools |
| `REMOTE_PYTHON` | Driver Python, normally under `REMOTE_CODE` |
| `STUDY_PYTHON` | Optional existing driver for frozen runs; otherwise uses `REMOTE_PYTHON` |
| `REMOTE_STUDIES_ROOT` | Your server directory for studies |
| `LOCAL_STUDIES_ROOT` | Your local directory for collected studies |
| `WORKER_PYTHON` | Absolute host-local worker Python path for fresh measurements |
| `MODEL_CACHE` | Optional model Hub cache for fresh measurements |

Keep experiment choices in the shared [study registry](../../configs/studies.toml),
not in separate `.env` files. Each command names its study. Saved-result
reproduction and publication builds need no `.env` or server connection.

## New measurement presets

Choose the comparison in the [experiment list](../experiments.md) and check its
[configuration matrix](../proposal/experiment-plan.md), then use its preset:

| Preset | Comparison |
|---|---|
| `large-principal` | [Placement, strong scaling and batching](../../configs/experiments/large/principal.toml) |
| `large-execution-policy` | [Document-owned versus independent chunks](../../configs/experiments/large/execution-policy.toml) |
| `large-workload-scaling` | [Workload size and reduced weak scaling](../../configs/experiments/large/workload-scaling.toml) |
| `large-estimated-compute` | [Estimated-compute placement](../../configs/experiments/large/estimated-compute.toml) |
| `large-input-shape` | [Short batches versus longer scalar inputs](../../configs/experiments/large/input-shape.toml) |

Use `af` to continue its existing frozen campaign. Historical names, such as
`principal`, select their original inputs and saved reproduction recipes.
`./scripts/study studies` lists available actions for every name.

## Choose the task

| Task | Command |
|---|---|
| List presets and saved recipes | `./scripts/study studies` |
| Prepare a fresh input-shape study | `./scripts/study prepare large-input-shape` |
| Preview an existing study | `./scripts/study plan af` |
| Continue and analyze | `./scripts/study resume af --analyze` |
| Check progress | `./scripts/study status af` |
| Collect a stopped study | `./scripts/study collect af` |
| Analyze collected results | `./scripts/study analyze af` |
| Reproduce saved measurements | `./scripts/study reproduce principal` |

Commands print their output locations. Omit `--output` during normal use.
The optional menu opened by `./scripts/study` displays the equivalent command.

## 2. Prepare the server tools once

Connect through the Waterloo campus network or VPN. Configure your account and
paths above, then run:

```bash
./scripts/study connect af
```

Type `exit` to return locally. With the study and environment idle, install the
command-line tools:

```bash
./scripts/study deploy af
./scripts/study remote-setup af
```

Use the [runtime guide](runtime.md) to prepare worker environments and pinned
model assets on the required hosts. Use the existing Spark pool; the
[cluster guide](../cluster.md) explains booking and service ownership.

## 3. Run the frozen experiments

### Fresh measurements

Select a preset, for example:

```bash
./scripts/study prepare large-input-shape
```

This freezes the current implementation with the preset's inputs and declared
comparisons, installs the frozen inputs on the server and prints a new study
identifier. It does not submit inference.

Before launching the new study:

1. Reserve the pool using the [booking procedure](../cluster.md#booking-and-shared-cluster-rules).
2. Run the [runtime and real-model smoke checks](runtime.md#validate-hosts-and-the-existing-cluster).
3. Validate exact-shape GPU capacity and the actual-manifest CPU preparation
   preflight using the [calibration procedure](calibration.md).
4. Review the printed plan command, then use the printed resume command.

A successful freeze does not complete these preflight checks. Use the new
identifier for subsequent status, collection and analysis commands.

### Continue an existing study

For a stopped study already on the server, collect its plans before resuming:

```bash
./scripts/study collect af
./scripts/study plan af
./scripts/study resume af --analyze
```

Reserve the pool and verify the required preflights before resuming GPU work.
`resume` skips accepted runs; it does not reset a completed campaign.

The controller saves and checksum-verifies each result locally before submitting
the next run. It runs detached and performs the requested analysis after
checkpoint verification. Keep the local computer awake, powered and connected,
with the laptop lid open. Closing the terminal leaves the controller running;
laptop sleep interrupts its local control and transfers.

While it runs, use status rather than starting another controller or collecting:

```bash
./scripts/study status af
```

Errors stop the queue for review. Use the [execution controls](study-cli.md#execution-controls)
for a time limit or an explicitly reviewed retry.

## 4. Collect and verify results

Resume collects each run automatically. To collect a stopped study run elsewhere:

```bash
./scripts/study collect af
```

Find the local copy under `LOCAL_STUDIES_ROOT/<study-directory>/`:

| Location | Contents |
|---|---|
| Campaign directories | Frozen inputs and collected per-run results |
| `bundles/` | Compressed checksum bundles |
| `snapshots/` | Verified whole-study snapshots from collection |
| `evidence/` | Link to the latest verified snapshot |
| `status.json`, `control/` | Progress, logs and transfer receipts |

Collection verifies archive and member checksums before publishing a snapshot.
Check server quota and local space before a longer run. Never remove active
results; verify a retained archive using the
[bundle procedure](result-bundles.md#transfer-and-verify) before removing a
completed expanded copy.

## 5. Generate charts and reproduce them

For collected results from a stopped study:

```bash
./scripts/study analyze af
```

Read the printed output directory and its `workflow.json` for exports and declared
output-check decisions. See [result exports](result-exports.md) for generated
files and metric definitions.

For saved measurements, restore the required archives and checksum companions
at the locations in the [evidence index](../../evidence/README.md), then run:

```bash
./scripts/study reproduce principal
```

This verifies and extracts the saved evidence, runs its recorded analysis and
checks the reproduced outputs. It does not download missing archives or run
inference. Check the recorded [exit decision](study-cli.md#quality-and-exit-decisions);
inconclusive output preservation is not a successful quality decision.

## 6. Build the report and use the presentation

Regenerate publication assets from the tracked compact inputs:

```bash
make publication-assets
make check-publication
make report
```

These commands need no raw archives or server access. Install the TeX tools
listed in the [paper build guide](../report/how-to.md) before `make report`.
The PDF is `docs/report/report.pdf`. Choosing a study for analysis does not
change which results the publication uses; consult the
[evidence map](../report/evidence-map.md) when updating it.

Open the tracked [presentation](../presentation/presentation.pptx) in PowerPoint.
Its [editing guide](../presentation/README.md) describes the optional supporting-slide
updater and its separate authoring runtime. `make publication-assets` does not
rebuild the deck.
