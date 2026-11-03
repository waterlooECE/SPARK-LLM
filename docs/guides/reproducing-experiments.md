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
| `REMOTE_STUDY` | Server directory containing the selected frozen campaigns |
| `REMOTE_PYTHON` | Driver Python environment, normally under `REMOTE_CODE` |
| `STUDY_PYTHON` | Optional existing driver for frozen runs; defaults to `REMOTE_PYTHON` |
| `STUDY_CAMPAIGNS` | Frozen campaign directory names in execution order; defaults to `principal natural` |
| `STUDY_DEFERRALS` | Optional local review file for unavailable conditions |
| `STUDY_MAX_HOURS` | Optional new-block admission window in hours; empty means no time limit |
| `LOCAL_STUDY` | Local destination for evidence and generated outputs |

Team members need their own Waterloo account and SSH access to `ecetesla1`,
`ecetesla2` and `ecetesla4`. The controller checks each host directly. Use your own
tooling and result directories; `.env` contains the connection settings, not
passwords or private-key contents. The existing cluster endpoints and booking
procedure are in the [cluster guide](../cluster.md).

The saved campaign configurations contain the server paths and pinned model
revision. They also retain the scientific controls, so you do not edit them for each run.
For another study, change the study locations in `.env`; the commands stay the same.

If your worker Python or cache paths differ from a retained configuration, create
a new campaign with those paths and the same scientific controls. Keep the
original campaign unchanged. The [runtime guide](runtime.md) describes worker
environments and model caches. Reproducing the saved measurements and figures
locally needs no cluster access.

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
The equivalent environment setting is `STUDY_CAMPAIGNS="execution-policy"`,
which lets the same `make preview-all` and `make run-all` commands select that
study. Use `ENV_FILE=...` for a separate local environment file.

For a bounded booking, set `STUDY_MAX_HOURS` in that environment file. The
controller finishes and collects an admitted A/B block before stopping with
`time_budget_reached`; this is not a hard job-termination deadline. Leave room
inside the reservation for the longest block and collection. Resume with the
same commands in a later booking. See the
[session limit procedure](experiment-runner.md#limit-a-sequential-session).

After reviewing a stopped incomplete attempt, add `--retry-run RUN_ID` to that
controller command. Repeat the option only for other reviewed runs that need a
retry. The frozen inference runner creates a new numbered attempt; the
controller collects its complete attempt history and keeps the earlier receipts.
Completed, locally verified runs are skipped. Retries remain explicit and are
marked as outside their original randomized position.

For a reviewed unavailable condition, set `STUDY_DEFERRALS` to its local review
file. The [deferral procedure](experiment-runner.md#continue-after-a-reviewed-capacity-failure)
preserves failed and missing comparisons while running the remaining feasible
conditions. Its final state is `study_incomplete`; the selected results and
verified checkpoint can be analyzed without claiming the original grid finished.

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
make collect
```

A new campaign uses a new output directory. Retained campaigns are never reset.
Collect the frozen study once before `make preview-all`, so the local controller
has the same plans and source as the server.

## 4. Collect and verify results

`make collect` creates a fresh checksum bundle on the server and copies it locally.
It verifies the archive before extracting a new snapshot. Earlier snapshots stay
available, and local pointers update only after verification succeeds.
Run it after jobs and samplers have stopped.

The first collection also prepares any missing local working campaigns for the
sequential controller. Existing working campaigns keep their local evidence;
the new verified snapshot remains the input for chart generation.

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

### Storage and cleanup

For the 1,000-report AF study, budget about 200 MB of expanded results and
25–40 MB per compressed run bundle. These are estimates extrapolated from
retained smaller runs, not measured AF result sizes. A first 16-hour batch is
expected to produce about 2–3 GB including archive copies; allow 10 GiB of
working headroom. Reserve 20 GiB for the full 54-run campaign. Check account
quota as well as filesystem free space before launching.

Keep the per-run local backup and archive checksums. Never delete raw results
from an active campaign. After a completed campaign has stopped, its expanded
server copy can be removed only after verifying the matching local archive's
SHA-256 and checking every member against that server copy using the
[bundle tools](result-bundles.md#transfer-and-verify).
Retain shared input files referenced by other campaigns, installed environments
and model caches. Optional uv cache cleanup should use uv's managed pruning
command after checking that environments do not depend on cache symlinks.

## 5. Generate charts and reproduce them

Run these commands after collection and verification of a stopped study copy.
They use local evidence and do not need GPUs:

```bash
make charts
make charts CAMPAIGN=natural
make reproduce-charts
```

For another study, use its environment file and campaign directory name with
the same commands, for example
`make charts ENV_FILE=.env.my-study CAMPAIGN=my-campaign`.
For any other copied campaign, the [export command](result-exports.md#generate-an-export)
accepts its path directly. Exports and offline quality checks take the same
campaign lock, so run them one at a time on a given copy.

Charts are PDF/PNG files under `figures/`; numeric tables are CSV/LaTeX under
`tables/`. Each export records input/output hashes and its analysis source.
`reproduce-charts` reruns that saved exporter in its pinned environment. It checks
saved hashes for every table and figure, along with the underlying plot data. Add `CAMPAIGN=natural`
to reproduce the natural export. Earlier exports remain available.

The export contains per-run observations and comparison tables, with
`campaign-summary.json`, `plot-data.json` and `provenance.json`. It does not copy
the complete raw campaign. Keep the verified bundle separately for revalidation
and rescoring; do not retain only medians or chart images.

Throughput is reported as accepted documents/s and source tokens/s. GPU-time
efficiency is reported as documents per allocated GPU-hour.
`tables/work-aware.csv` and the work-aware figures show generated work and actual
batch filling beside throughput. `metric-definitions.json` distinguishes
complete-job rates from rates over summed generation intervals.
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

To regenerate the selected study's figures and tables:

```bash
make publication-assets
make check-publication
```

These commands use tracked per-run records and compact publication inputs.
They need no raw archives. Revalidating traces or recalculating summary quality
requires the original bundles and the separate commands in the
[evidence guide](../../evidence/README.md). For a newly collected experiment,
run the exports in step 5 before selecting its results for publication.

With TeX Live (`latexmk`, `pdflatex`, `bibtex`) on your local `PATH`:

```bash
make report
```

The report includes the versioned, audited observations from the separate benchmark cohorts.
The [report guide](../report/how-to.md) covers selecting figures.

The editable local [presentation](../presentation/presentation.pptx) is versioned with the code.
Its native chart values and comparison diagrams are generated from the saved evidence.
See the [presentation guide](../presentation/README.md) for rebuilding it.

`make presentation` rebuilds the deck after configuring the local authoring
runtime. `make check-publication` checks the saved deck without that runtime and
also runs in CPU CI. The report PDF workflow runs after pushes to `main`.

The [saved evidence index](../../evidence/README.md#reproduce-the-complete-study)
provides local commands for the complete 84-run study. Its output-preservation
checks return exit 3 for changed summaries; timing completion does not convert
that decision into a pass. New batch-controller submissions retain timestamped
pool-check receipts in `control/` before each new inference run.
