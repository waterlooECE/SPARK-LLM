# Study 2: placement and tensor batching

This folder holds a copy of the Study 2 (`placement-batching`) results taken
from the shared campaign. The originals remain unchanged in
`results/cloud/large-shared-20261107T003032130815Z/0fb6d67b6c0f8f2fac30/`.

- Campaign: `0fb6d67b6c0f8f2fac30`
- Runs: 24 (profiles `high` and `low`, policies `A` and `B`, placement `p3`,
  batch widths `b1` and `b4`, three repetitions each)
- Documents per run: 500 on 3 GPU workers with 12 partitions

## Contents

| Path | Description |
|---|---|
| `runs/<run-id>/attempt-0001/` | Raw run folders, copied byte-for-byte from the campaign `runs/` folder. |
| `index/study-2-runs.csv` | Rows of the campaign run index where `experiment_number` is 2. |
| `index/campaign-experiment-runs.csv` | The complete campaign run index, kept for reference. |
| `summary/study-2-ecetesla.json` | Copy of `docs/report/data/study-2-ecetesla.json`, the per-run timings and derived effects used by the report. |

`campaign/` and `export/` are produced by `results/export-study-2.sh` (run in
WSL), which follows the Study 6-7 export: `export/figures/` holds the figures
as PNG and PDF and `export/tables/` holds the CSV and LaTeX tables.

The width-one (`b1`) runs are the scalar controls shared with Experiment 1.
