# Find experiment results

Open the [Google Drive project folder](https://drive.google.com/drive/folders/1xZs7jxTpTjHfzB8Cs7va9jDOSG0MH63H),
then `results/`.
Use the [experiment-to-run map](../experiment-runs.md) to identify the runs for
your experiment. Runs are handled as a common step; analysis tasks use the saved
results and do not submit new GPU jobs.

```text
SPARK-LLM/
  results/
    large-shared-20261107T003032130815Z/
    af-natural-20261103/
```

The paths below were checked against local upload receipts on 7 November 2026.
They are recorded locations, not a live listing or a claim that every planned
run is already available. The mapping CSV includes planned runs before they
finish.

## Choose the right folder

| Experiment | Folder under `SPARK-LLM/results/` | Where to start |
|---|---|---|
| Studies 1–8, including the new 500-report natural batching check | `large-shared-20261107T003032130815Z/` | Open campaign `0fb6d67b6c0f8f2fac30`, then `index/` and `runs/`. |
| Study 4's separate 1,000-report AF placement comparison | `af-natural-20261103/` | Open campaign `f072c4787eaccd04933e`, then `complete/bundles/`. |

The date in a folder name identifies a prepared instance. It is not an experiment
number. A campaign-ID subfolder identifies its frozen inputs and run plan.
Keep results from different campaigns separate, even when their run names match.

## Shared runs: `large-shared...`

Inside `results/large-shared-20261107T003032130815Z/0fb6d67b6c0f8f2fac30/`:

1. Open `index/<mapping-hash>/experiment-runs.csv`. Filter `experiment_number`
   to your study number and note its `run_id` values. Use this generated map for
   the selected campaign; the repository CSV is a planning overview.
2. Find each run under `runs/<run_id>/attempt-0001/`, or its recorded retry
   directory. Use the campaign reports to identify accepted attempts; do not
   select an attempt just because it has the largest number.
3. Open `bundles/` within the attempt directory. Download the required archives
   and their matching `.sha256` files. The receipt `upload-complete.json` lists
   the exact filenames and hashes.

| File or folder | What it contains |
|---|---|
| `*-reports.tar.gz` | `runs.csv` and `summary.json` from that campaign checkpoint. These reports can contain several runs; filter them using the map. Do not add repeated checkpoint copies together. |
| `*-attempt.tar.gz` or `*-attempts.tar.gz` | Detailed execution evidence for the attempt or retained retry history, including available outputs and traces. |
| `control/` | Collection, validation and resource-check records for the checkpoint. |

For example, `r001-principal-high-b-p3-b1` is one run used by several studies.
Those studies analyse the same saved observation. The generated map lists every
membership; the folder is not owned by another experiment task.

Once stage reports are uploaded, `stages/<stage>/<snapshot-hash>/` contains
campaign reports and audit records. Files retain their original relative paths,
such as `shared/reports/runs.csv`. Use the audit and receipt to determine what
the snapshot covers; a directory name alone does not establish completeness.

## AF results: `af-natural...`

This completed campaign was uploaded as whole-campaign archives, so it has a
different layout from the shared per-run uploads:

```text
results/af-natural-20261103/f072c4787eaccd04933e/complete/
  bundles/
    af-analysis-complete-20261107.tar.gz
    af-analysis-complete-20261107.tar.gz.sha256
    natural-partition-evaluation-complete.tar.gz
    natural-partition-evaluation-complete.tar.gz.sha256
  control/
  upload-complete.json
```

Start with **`af-analysis-complete-20261107.tar.gz`** for analysis. After verified
extraction, its useful paths are:

| Path | What to use it for |
|---|---|
| `natural-partition-export/tables/` | Per-run measurements, attempts, paired A/B comparisons, worker measurements and phase times. |
| `natural-partition-export/figures/` | Generated figures. |
| `natural-partition-export/campaign-summary.json` | Campaign counts and calculated results. |
| `natural-partition-quality/quality-report.json` | Required output comparisons and their quality decisions. |
| `workflow.json` | The analysis inputs, commands and output locations. |
| `cache/` and `logs/` | Analysis support files and command logs, rather than additional experiment runs. |

Use **`natural-partition-evaluation-complete.tar.gz`** when you need original
summary text, raw traces or a fresh execution/quality check. It contains the
saved study, including `natural-partition/` and its attempt history. The 54 run
IDs in the mapping table identify records inside this archive; they are not 54
separate cloud downloads.

The repository also has [compact AF evidence](../../evidence/af-natural/README.md)
for reproducing the selected publication figures without downloading the raw
archive. The [AF Drive receipt](../../evidence/af-natural/cloud-backup-google-drive.json)
records the archive names, hashes and verification.

## Nebula results on the local computer

Nebula uses local storage rather than cloud uploads. On the experiment owner's
computer, start with [the local Nebula index](../../results/experiments/NEBULA-RESULTS.txt).
Its companion `nebula-results-index.json` records verified snapshots, campaign
IDs, accepted run IDs, archive locations and cleanup receipts.

| Local directory under `results/experiments/` | Evidence |
|---|---|
| `nebula-input-shape-20261106T133859625738Z/` | Earlier 1.5B cohort, 256-token output cap, 33 successful runs. |
| `nebula-input-shape-20261108T202128086231Z/` | Completed 1.5B cohort, 1,024-token output cap, 33 successful runs; quality remains inconclusive. |
| `nebula-input-shape-7b-20261108T202145290172Z/` | Completed 7B 1,024-token cohort, 33 successful runs, full audit and completed analysis; quality inconclusive. |

The November 11 collection is under each study's
`snapshots/20261111T113943Z/`. It preserves separate `runs/` and `checkpoints/`
views; these are copies of the same observations, not additional repetitions.
Earlier snapshots and bundles retain their original locations. The index also
identifies output-budget calibration, earlier readiness and failed setup records.
Readiness pilots do not count as benchmark repetitions.

All 39,618 inventoried files were SHA-256 verified in restored local directories
before removing covered bulk copies and driver archives from Nebula. Server logs,
frozen provenance and the checkpoint/audit evidence needed by pending work remain.
Transfer and removal receipts for that collection are under
`results/operations/nebula-offload-recovery-20261111T113943Z/`.

The completed 7B cohort is under `snapshots/20261116T152433Z/`, with separate
`runs/` and `checkpoints/` views. All 18,403 files, including completed analysis
and coordinator records, were SHA-256 verified after download and restoration.
Only covered bulk payloads and duplicate driver archives were then removed;
checkpoint archives, logs and audits needed by 32B remain on Nebula. Receipts
are under `results/operations/nebula-local-import-20261116T152433Z/`. The
[retained model comparison](../../evidence/nebula-model-comparison/README.md)
joins this cohort to the existing 1.5B 1,024-token copy without double-counting it.

## Other folders and files

| Name | Meaning |
|---|---|
| `frozen/` | Saved source, configurations, manifests and comparison declarations. Its archive can be nested under `control/backups/<campaign-id>/`; consult the upload receipt for the exact path. These are inputs, not measured results. |
| `readiness/` | Environment, capacity and input checks performed before the measured campaign. Do not count them as benchmark repetitions. |
| `index/` | The experiment-to-run mapping and checksum. It describes planned membership, not execution progress. |
| `upload-complete.json` | A verified upload inventory. It establishes file transfer integrity, not scientific acceptance or campaign completion. |
| `*.sha256` | The checksum companion for an archive or CSV. Download it with the corresponding file. |
| `bundle-manifest.json` | The file inventory and checksums inside a result archive. |
| `_upload-tests/`, if present | Synthetic storage tests. They do not supply experiment measurements. |

Historical 48-report evidence and capacity diagnostics are separate evidence
sets. Do not select them as replacements for the planned 500-report comparisons.
If a folder is not identified here, check its frozen plan and upload receipt
before assigning it to an experiment.

## Verify downloads and analyse locally

Keep each archive with its checksum and follow
[Transfer and verify](result-bundles.md#transfer-and-verify). Extract to a new
local directory; keep the original archives unchanged. For multiple checkpoint
archives, use separate extraction directories rather than overwriting one with
another.

Use the [measurement reference](../reference/measurements.md) to interpret the
fields and the experiment's linked analysis protocol for its comparisons. The
[analysis guide](result-exports.md) explains exports and figure generation from
a complete verified copy. A new raw export needs the campaign's frozen inputs
and applicable attempts, not just one reports archive.

If a required run, attempt or comparison is missing, record the gap. Upload
success and the presence of a timing value do not by themselves establish a
complete comparison.
