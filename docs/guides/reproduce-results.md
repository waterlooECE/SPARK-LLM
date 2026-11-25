# Rebuild figures from saved results

Use the tracked compact measurements to regenerate the figures and tables used
by the report and presentation. No historical raw archive, dataset, model or
server connection is needed. Start with [local installation](install.md) and run
commands from your local repository root.

## Rebuild publication outputs

1. Generate a separate copy of the selected figures and tables:

   ```bash
   ./scripts/study publication assets
   ```

   The command prints a new directory under `results/publication-cli/`. Its
   `assets/` directory contains the figures, tables and shared chart data;
   `workflow.json` records processing. The original measurements and maintained
   publication files stay in place.

2. Inspect the generated plots and their provenance. The inputs retain
   individual repetitions and configurations, with the recorded quality
   decisions. Use the [evidence map](../report/evidence-map.md) to find the
   measurements supporting a figure or claim.

3. Build a separate report PDF using the
   [report procedure](../report/how-to.md#build-the-paper), which gives the TeX
   prerequisites and command for a comparison build.

Open the tracked [PowerPoint](../presentation/presentation.pptx) for the talk.
Follow the [presentation guide](../presentation/README.md) to edit it or use its
optional updater. Figure generation does not rebuild the deck.

To replace maintained publication assets, follow
[Generate figures and tables](result-exports.md#regenerate-the-selected-publication-assets).

## Export compact experiment summaries

Run the export from the repository root.

```bash
.venv/bin/python scripts/export_experiment_summaries.py
```

The script prints a new directory under the Git-ignored
`results/experiment-summaries/`. Use `--output results/my-export` to give the
directory a name. The export includes the compact measurements, timing and
configuration receipts, and saved quality results in `inputs/`. It builds
`assets/figures/`, `assets/tables/` and `assets/data/` from that snapshot. The
figure PDFs and PNGs are ready to use in the report and slides.

`manifest.json` records the exported files and their hashes. It also lists the
local streaming follow-up if its verified results are missing. The export can
reproduce the publication figures and support review of the recorded results.
Fresh trace validation and summary rescoring still require the raw results.

## Run your own experiments

Use [experiment preparation](prepare-experiment.md) to create a separate instance
from the selected preset. Follow [run and monitor](run-experiments.md), then
[collect](collect-results.md) and [analyze your results](result-exports.md#generate-an-export-from-collected-results).
These steps do not require our historical raw checkpoints.

A new instance and its analysis have their own output directories. Retain the
per-run measurements and supporting configuration records described in
[Keep the results used by a publication](result-exports.md#keep-the-results-used-by-a-publication).
Selecting them for the report or presentation is a separate, reviewed change.

## Optional historical raw reanalysis

Use this only when you already hold a historical raw checkpoint and want to
repeat its validation or quality scoring. The registry's saved recipes are
separate from fresh experiment preparation and compact publication builds.
For example:

```bash
./scripts/study doctor principal --workflow reproduce
./scripts/study reproduce principal
```

The recipe requires the archives, checksum companions and supporting files
listed in [the registry](../../configs/studies.toml) and
[evidence index](../../evidence/README.md). It does not download missing archives
or run inference. Outputs are written under `results/reproductions/` without
replacing retained evidence.

Read `execution`, `reproduction` and `quality` in `workflow.json` using the
[exit-status reference](../reference/study-cli.md#quality-and-exit-decisions).
The historical principal recipe retains status `3`; its
[recorded quality decisions](../findings.md#quality-and-correctness) remain unchanged.
