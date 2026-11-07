# Generate figures and tables

Use a collected campaign when you want plots from your own study. To regenerate
the figures already selected for the paper and presentation, use the maintained
publication inputs instead. An analysis export does not change that selection.

Complete [local installation](install.md) first. Run the commands below from the
repository root on your local machine. They use CPU analysis and do not submit
inference.

## Generate an export from collected results

Start with a stopped campaign or a verified snapshot from
[collection](collect-results.md). Keep its required output-pair declaration with
it. The study CLI needs the instance registration and storage roots in your
personal `.env`, even though analysis itself makes no server connection.

1. [Select the prepared or existing study](reproducing-experiments.md#select-a-prepared-or-existing-study),
   then analyze it:

   ```bash
   ./scripts/study analyze "$study"
   ```

   The [CLI reference](../reference/study-cli.md#analyze-collected-results) defines
   evidence selection and the `--source` override for reviewed conflicts.

2. Read the printed output directory and `workflow.json`. Each campaign has a
   separate `CAMPAIGN-export/` and `CAMPAIGN-quality/` directory. The workflow
   runs the exporter and the declared output checks; specialist reviews remain
   separate commands, such as the [input-shape review](input-volume.md#analyze-the-collected-results).

   The [storage reference](../reference/execution.md#study-identifiers-and-result-storage)
   gives the paths for standalone analysis and analysis requested by `resume`.

3. Inspect accepted/planned counts and missing comparison partners before using
   the plots. Only freshly validated successful runs supply numerical values.
   Failed, excluded and unfinished attempts remain visible. An export can finish
   while the campaign is incomplete.

4. Inspect `tables/` and `figures/` inside the export. Tables retain per-run
   observations and comparisons; plots are written as vector PDF and PNG.
   `plot-data.json` records the plotted values, and `provenance.json` binds the
   inputs, analysis source and outputs to their hashes. A frozen analysis protocol
   is retained as `analysis-plan.json` when present.

Use the [measurement reference](../reference/measurements.md#export-fields-and-figures)
for fields, signs and denominators, its
[preservation rules](../reference/measurements.md#output-preservation) for quality
decisions and the [exit-status reference](../reference/study-cli.md#quality-and-exit-decisions)
to interpret the workflow result.

For a standalone campaign without a study registration, generate an export
with explicit paths:

```bash
.venv/bin/python scripts/export_results.py \
  --campaign /absolute/path/to/verified-copy/campaign \
  --output /absolute/path/to/new-analysis-export
```

This form needs no `.env`. Run the
[declared output comparison](instrumentation.md#offline-summary-comparison)
separately on the same campaign. The exporter rebuilds analysis from raw traces,
metrics, summaries and quality inputs, rather than trusting a saved campaign
report. Its output must be a new directory outside the campaign. It checks input
hashes before and after analysis and uses the campaign lock; leave other writers
stopped while it runs.

## Regenerate the selected publication assets

For a separate comparison copy, use
[Rebuild figures from saved results](reproduce-results.md#rebuild-publication-outputs).
To replace the maintained figures and tables, run:

```bash
make publication-assets
make check-publication
```

The first command also saves a build copy under `results/publication-assets/`
and replaces generated assets under `docs/report/`. Review the changed plots
and tables together with their provenance before committing them.

These commands use the selected publication inputs. To adopt a new result, follow
the [retention and selection procedure](#keep-the-results-used-by-a-publication).

Build the PDF with the [report procedure](../report/how-to.md) and update the
[presentation](../presentation/README.md) through its own procedure.

## Keep the results used by a publication

For a new study, keep compact records with individual run values rather than
only condition averages. Give each selected evidence set a separate name under
`evidence/`; adopting it does not replace an earlier checkpoint.

Retain the export's per-run and attempt tables with its paired comparisons.
Keep full-precision plotted values, metric definitions and provenance. A checked
compact representation can replace redundant repeated JSON arrays; the
[AF checkpoint](../../evidence/af-natural/README.md) gives an example. The quality assessment supplies per-document scores and hashes,
declared output pairs and their acceptance decisions. Include the frozen plan
and resolved configurations, with the input manifests, analysis protocol and
source/lockfile identity needed to interpret those measurements.

Verify the complete comparison set and decide which claim the selected records
support. Update the [evidence map](../report/evidence-map.md) and checked inputs
together, including configuration scope and inconclusive quality decisions.
The publication preparation and plotting code names its evidence sources
explicitly, so adopting a new cohort may also need an input or plotting change.
Do not edit exported scientific values by hand or replace original evidence.

Raw traces, generated summary text and complete working bundles can stay in
ignored local storage. They are needed to revalidate execution or rescore text,
but routine publication builds use the selected compact records. Follow the
[raw-bundle storage rules](result-bundles.md#store-the-evidence) for backups and
any later cleanup.

## Reproduce the same export

Keep the original result bundle and the export. To rerun a saved exporter, use
its own pinned environment rather than the older inference source:

```bash
cd /absolute/path/to/analysis-export/source
uv sync --frozen --extra data --extra evaluation --extra analysis
PYTHONPATH=src .venv/bin/python scripts/export_results.py \
  --campaign /absolute/path/to/another-verified-copy/campaign \
  --output /absolute/path/to/reproduced-analysis-export
```

Compare scientific output hashes with the original export's `provenance.json`.
Byte-identical images require the same pinned environment; different operating
systems or binary library builds may render differently. The
[bundle tool](result-bundles.md) can preserve the export and its saved source.
