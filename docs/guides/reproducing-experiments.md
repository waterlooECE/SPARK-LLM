# Reproducing the study

Run all commands below **on your local machine, from the repository root**.
Make uses SSH for server work. You only need an interactive connection for
inspection or troubleshooting.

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

For an idle, configured pool, validate real-model execution and run the stages:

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

Run one line at a time and inspect each stage before continuing. `run` uses the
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

With TeX Live (`latexmk`, `pdflatex`, `bibtex`) on your local `PATH`:

```bash
make report
```

The report includes the versioned, audited observations. It can also use the
latest principal/natural exports, which must be complete benchmarks.
The [report guide](../report/how-to.md) covers selecting figures.

The editable local [presentation](../spark-llm.pptx) is versioned with the code.
Use the exported figures for its result slides. `make help` lists the commands.
