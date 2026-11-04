# Reproducible tables and figures

Export a stopped, retained campaign after verifying its result bundle. The
exporter rebuilds campaign analysis and revalidates raw traces, metrics, summaries
and quality inputs. It does not trust a saved `reports/summary.json` or launch GPU
work. Original campaign files and frozen run source remain unchanged.

## Generate an export

From the repository root, install the pinned CPU plotting extra:

```bash
uv sync --frozen --extra data --extra evaluation --extra analysis
.venv/bin/python scripts/export_results.py \
  --campaign /absolute/path/to/copied-study/campaign \
  --output /absolute/path/to/new-analysis-export
```

The output must be a new directory outside the campaign. The exporter uses the
campaign lock, checks input hashes before and after analysis, and publishes only
after tables and figures finish. Do not run other writers against the evidence.
Missing/failed/excluded/invalid attempts remain visible. Only freshly validated
successful runs contribute numeric values. Export success does not mean the
campaign is complete or its hypotheses are supported.

## Use the export

`tables/` contains per-run observations and comparison tables. `figures/` contains
vector PDF and PNG plots; `plot-data.json` retains their numeric inputs.
Check accepted/planned counts and unavailable partners before selecting a result.
`provenance.json` records inputs, source and output hashes. A frozen analysis
protocol is retained as `analysis-plan.json` when present.

Use the [measurement reference](../reference/measurements.md#export-fields-and-figures)
for table fields, signs and denominators. Do not edit exported scientific values
by hand. Follow the [report procedure](../report/how-to.md) to prepare publication
inputs and rebuild charts from checked records.

## Reproduce the same export

Keep both the original result bundle and the export. To rerun the saved exporter,
use its own pinned environment rather than the older run source:

```bash
cd /absolute/path/to/analysis-export/source
uv sync --frozen --extra data --extra evaluation --extra analysis
PYTHONPATH=src .venv/bin/python scripts/export_results.py \
  --campaign /absolute/path/to/another-verified-study-copy/campaign \
  --output /absolute/path/to/reproduced-analysis-export
```

Compare file hashes with the original export's `provenance.json`. Numerical tables
and plots are generated from saved observations; do not edit scientific values by
hand. Byte-identical image reproduction is checked in the same pinned environment;
different operating systems or binary library builds may render differently.
The [bundle tool](result-bundles.md) can also preserve an export directory.

For changes to the exporter, run `make test`; rendering checks require the
analysis extra. See the [testing guide](testing.md).
