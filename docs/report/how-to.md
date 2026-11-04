# Build the paper and figures

Start with the [reproduction guide](../guides/reproducing-experiments.md) for
experiment execution and collection. This page covers local publication builds.
Use the [evidence map](evidence-map.md) to locate a finding's original measurements;
research interpretation belongs in [findings](../findings.md) and the paper.

## Build the paper

After `make setup`, install TeX Live with `latexmk`, `pdflatex` and `bibtex` on
`PATH`. Run from the repository root:

```bash
make report
```

Open `docs/report/report.pdf`. Build inputs, logs and checksums are saved under
ignored `results/report-builds/`. The builder checks asset hashes and rejects
unresolved citations, references and overflowing boxes.

To build in a new directory without replacing the maintained PDF:

```bash
./scripts/study publication build
```

The command prints the directory containing `report/build/report.pdf` and its
workflow receipt. Neither build requires servers, raw archives or GPU packages.

After a push to `main`, including a merge, download `final-report` from the
successful **Build LaTeX report** GitHub Actions workflow. CI uses TeX Live 2026.
Pull requests run CPU and saved-publication checks, without building a PDF.
Generated PDFs stay outside Git; commit the source and checked assets.

## Regenerate figures and tables

```bash
make publication-assets
make check-publication
make report
```

`publication-assets` reads the tracked compact inputs and publishes checked
`figures/`, `tables/` and shared `data/` under `docs/report/`. It also saves a
new copy under `results/publication-assets/`. Inspect changed plots and commit
assets together with any changed plotting source.

To generate a comparison copy without replacing tracked assets:

```bash
./scripts/study publication assets
```

Use its printed `assets/` directory. Both forms work without raw archives and
preserve the publication's selected evidence. They do not adopt newly analyzed
results or rebuild the PowerPoint. Update the deck separately using the
[presentation guide](../presentation/README.md).

## Evidence and reproduction

Routine publication builds verify the compact inputs; they do not repeat raw
trace validation or rescore summaries. Use the
[saved-result procedure](../guides/reproducing-experiments.md#5-generate-charts-and-reproduce-them)
for full offline reanalysis.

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

Keep original evidence unchanged. When selecting new publication results, update
the [evidence map](evidence-map.md) and the checked inputs together before
regenerating assets. Definitions and experimental settings are in the
[proposal](../proposal/proposal.md) and [configuration plan](../proposal/experiment-plan.md).
