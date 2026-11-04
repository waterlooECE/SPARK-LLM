# Build the paper and figures

Start with [local installation](../guides/install.md) and the maintained
publication assets in the checkout. Building the report needs no server
connection or raw result archives. Use the [evidence map](evidence-map.md) to
locate a finding's original measurements; research interpretation belongs in
[findings](../findings.md) and the paper.

## Build the paper

Install TeX Live with `latexmk`, `pdflatex` and `bibtex` on `PATH`. From your local
repository root, check the tools and build:

```bash
./scripts/study doctor --workflow publication
make report
```

Open `docs/report/report.pdf`. Build inputs, logs and checksums are saved under
ignored `results/report-builds/`. The builder checks asset hashes and rejects
unresolved citations, references and overflowing boxes.
Inspect the PDF before using it. A successful build checks the selected inputs
and compilation; it does not repeat scientific analysis or select new results.

To build in a new directory without replacing the maintained PDF:

```bash
./scripts/study publication build
```

The command prints the directory containing `report/build/report.pdf` and its
workflow receipt.

After a push to `main`, including a merge, download `final-report` from the
successful **Build LaTeX report** GitHub Actions workflow. CI uses TeX Live 2026.
Pull requests run CPU and saved-publication checks, without building a PDF.
Generated PDFs stay outside Git; commit the source and checked assets.

## Regenerate figures and tables

When figures or their selected inputs change, follow
[Generate figures and tables](../guides/result-exports.md#regenerate-the-selected-publication-assets)
before rebuilding the PDF. That procedure distinguishes a new comparison build
from replacing maintained assets. It also explains the explicit selection needed
to adopt newly analyzed results.

Update the deck separately using the [presentation guide](../presentation/README.md).
To create a submission archive after reviewing the PDF, follow
[packaging](../guides/packaging.md).

## Evidence and reproduction

Routine publication builds verify the compact inputs; they do not repeat raw
trace validation or rescore summaries. The
[saved-result procedure](../guides/reproduce-results.md) rebuilds figures from
those compact measurements. Historical raw reanalysis is an
[optional separate procedure](../guides/reproduce-results.md#optional-historical-raw-reanalysis).

To rebuild the compact publication inputs independently, restore the archives
and `.sha256` companions listed in
[their manifest](../../evidence/publication-inputs/manifest.json), then run:

```bash
make prepare-publication-inputs OUTPUT=results/compact-input-check
diff -r evidence/publication-inputs results/compact-input-check
```

Use a new output directory. Preparation verifies the archive and member bytes
before selecting original receipts and deriving diagnostics. Compare the
payloads and manifest; a preparation-source change can change the recorded
source hashes without changing scientific values.

To regenerate the intermediate report inputs separately:

```bash
make report-data OUTPUT=results/report-inputs
```

To select new publication results, use the
[retention procedure](../guides/result-exports.md#keep-the-results-used-by-a-publication).
Definitions and experimental settings are in the
[proposal](../proposal/proposal.md) and [configuration plan](../proposal/experiment-plan.md).
