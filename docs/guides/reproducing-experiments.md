# Reproducing the study

Run all commands below **on your local machine, from the repository root**.
Make uses SSH for server work. You only need an interactive connection for
inspection or troubleshooting.

For saved results only, run `make setup` and follow the
[local evidence reproduction commands](../../evidence/README.md). They need no
server connection or personal `.env`. The [report guide](../report/how-to.md)
lists the separate TeX prerequisites for building the PDF.

## 1. Set up once

Use Make with Bash to run the commands below. Server operations require SSH
and rsync. Install uv for the pinned Python environment; `.python-version`
selects Python 3.12.14.

```bash
make init
```

Edit `.env` once. Make loads it automatically and it stays outside Git.
Leave `SSH_KEY` empty to use your usual
SSH agent/configuration, or set it to your private key's path.

| Setting | Meaning |
|---|---|
| `SERVER` | Your account on `ecetesla1.uwaterloo.ca` |
| `REMOTE_CODE` | Separate checkout for the command-line tools |
| `REMOTE_STUDY` | Server directory containing the frozen `principal/` and `natural/` campaigns |
| `REMOTE_PYTHON` | Driver Python environment, normally under `REMOTE_CODE` |
| `STUDY_PYTHON` | Optional existing driver for frozen runs; defaults to `REMOTE_PYTHON` |
| `LOCAL_STUDY` | Local destination for evidence and generated outputs |

The saved campaign configurations contain the server paths and pinned model
revision. They also retain the scientific controls, so you do not edit them for each run.
For another study, change the study locations in `.env`; the commands stay the same.

```bash
make setup
make test
make connect
```

`connect` opens a server shell. Type `exit` to return before the following steps.
Use the Waterloo/campus connection required by your SSH setup.

## 2. Prepare the server tools once

```bash
make deploy
make remote-setup
make status
```

`deploy` copies the tooling source and fixtures into `REMOTE_CODE` without
transferring local settings or generated outputs. `remote-setup` installs the
pinned driver packages there. Neither changes the frozen campaign source or starts Spark.
The three worker environments and pinned model/corpus caches must already be
available; [runtime setup](runtime.md) covers restoring them.

## 3. Run the frozen experiments

Reserve the shared GPU pool using the [cluster booking procedure](../cluster.md).
If a checkpoint controller is running, use `make status` and let it finish.
`make run` and `make smoke` refuse to interfere with that controller.
Collection also requires it to have stopped.

For an idle, configured pool, complete the real-model smoke and capacity checks
before starting measured work. To continue the frozen study as one sequential batch:

```bash
make preview-all
make run-all
make status
```

`preview-all` revalidates the local campaigns and lists their remaining runs.
`run-all` starts a detached local controller. It follows the principal campaign's
saved stage order, then runs the natural campaign. Conditions retain their frozen
randomized order. Already verified runs are skipped.

For a separate supporting study, `scripts/run_study.py` accepts
`--campaigns execution-policy`, or several campaign directory names in the order
to run them. Supply that study's local and remote roots through the existing CLI
arguments. The default selection remains `principal natural`; use `--preview`
to inspect the selected frozen plans before `--background` starts the controller.

After reviewing a stopped incomplete attempt, add `--retry-run RUN_ID` to that
controller command. Repeat the option only for other reviewed runs that need a
retry. The frozen inference runner creates a new numbered attempt; the
controller collects its complete attempt history and keeps the earlier receipts.
Completed, locally verified runs are skipped. Retries remain explicit and are
marked as outside their original randomized position.

Each run is copied and checksum-verified locally before the next submission.
Each completed stage also receives a verified bundle. Failed or invalid work
stops the batch for inspection; retries are not automatic. The launch command
prints the batch log location. The controller's source is retained separately
from the campaigns' frozen inference source.

Keep the local computer awake and connected throughout the batch. On macOS the
launcher uses `caffeinate` to prevent idle sleep. Keep the laptop lid open and
power connected; the display can turn off. This controller does not run on the
server independently of the local computer.

After `make status` reports `study_complete`, use `make collect` to publish a
stopped snapshot for the chart and quality commands below.

To run individual stages instead:

```bash
make smoke
make run STAGE=length-scaling
make collect
make run STAGE=partition-control
make collect
make run STAGE=batching
make collect
make run CAMPAIGN=natural
make collect
```

For individual execution, run one line at a time and inspect each stage before
continuing. `run` uses the
campaign's frozen source and randomized order. It resumes remaining runs and
skips accepted runs; it does not repeat an already completed study.
`status` displays saved progress without submitting work.

For a new measured study, first prepare calibrated specifications and inputs
using the [principal campaign guide](principal-campaign.md). Select its new
`REMOTE_STUDY`, then freeze each specification already prepared on the server:

```bash
make freeze SPEC=/server/path/to/principal.local.toml
make freeze CAMPAIGN=natural SPEC=/server/path/to/natural.local.toml
```

A new campaign uses a new output directory. Retained campaigns are never reset.

## 4. Collect and verify results

`make collect` creates a fresh checksum bundle on the server and copies it locally.
It verifies the archive before extracting a new snapshot. Earlier snapshots stay
available, and local pointers update only after verification succeeds.
Run it after jobs and samplers have stopped.

```bash
make verify
```

Paths under `LOCAL_STUDY`:

| Location | Contents |
|---|---|
| `bundles/` | Original archives and checksums |
| `snapshots/` | Verified evidence, including frozen source and all attempts |
| `evidence/` | Pointer to the latest collected snapshot |
| `analysis/principal/latest/` | Latest principal tables and figures |
| `analysis/natural/latest/` | Latest natural-workload tables and figures |
| `reports/latest/build/report.pdf` | Latest report PDF |

Selected, verified checkpoints are also retained under tracked `evidence/`.
The [evidence index](../../evidence/README.md) provides local restore and chart
commands that need no server connection. Keep installed environments outside
the campaign directory: the bundle tool includes every regular file inside its
selected source, apart from its documented exclusions.

For additional ROUGE measurements and paired output checks, follow
[offline summary comparison](instrumentation.md#offline-summary-comparison).
It uses the collected local campaign and writes a separate analysis directory.
Its [required-pair check](instrumentation.md#check-required-output-preservation)
provides an opt-in acceptance decision for a named comparison set.
The [frozen-study declarations](instrumentation.md#declared-checks-for-the-frozen-fp16-study)
cover every planned repetition, including missing partners.

## 5. Generate charts and reproduce them

These commands use only local evidence and do not need GPUs:

```bash
make charts
make charts CAMPAIGN=natural
make reproduce-charts
```

Charts are PDF/PNG files under `figures/`; numeric tables are CSV/LaTeX under
`tables/`. Each export records input/output hashes and its analysis source.
`reproduce-charts` reruns that saved exporter in its pinned environment. It checks
saved hashes for every table and figure, along with the underlying plot data. Add `CAMPAIGN=natural`
to reproduce the natural export. Earlier exports remain available.

Throughput is reported as accepted documents/s and source tokens/s. GPU-time
efficiency is reported as documents per allocated GPU-hour.
Incomplete studies stay identifiable in the exports.
[Result exports](result-exports.md) explains the metrics and figure selection.

## 6. Build the report and use the presentation

To prepare the retained study's checked report inputs in a new local directory:

```bash
make report-data OUTPUT=results/report-data
```

This command needs no `.env` and preserves the existing records. The
[report guide](../report/how-to.md#evidence-and-reproduction) explains the
source checks and how to review the generated files.

With TeX Live (`latexmk`, `pdflatex`, `bibtex`) on your local `PATH`:

```bash
make report
```

The report includes the versioned, audited observations from the separate benchmark cohorts.
The [report guide](../report/how-to.md) covers selecting figures.

The editable local [presentation](../presentation/presentation.pptx) is versioned with the code.
Its native chart values and comparison diagrams are generated from the saved evidence.
See the [presentation guide](../presentation/README.md) for rebuilding it.

The [saved evidence index](../../evidence/README.md#reproduce-the-complete-study)
provides local commands for the complete 84-run study. Its output-preservation
checks return exit 3 for changed summaries; timing completion does not convert
that decision into a pass. New batch-controller submissions retain timestamped
pool-check receipts in `control/` before each new inference run.
