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

Open `results/report-preview/build/report.pdf`. Each successful `make report`
replaces this ignored preview, including its build inputs, logs and checksums.
A failed build leaves the previous preview in place.
The builder checks asset hashes and rejects
unresolved citations, references and overflowing boxes.
Inspect the PDF before using it. A successful build checks the selected inputs
and compilation; it does not repeat scientific analysis or select new results.

To keep a separate build instead:

```bash
make report OUTPUT=results/my-report
```

The PDF is `results/my-report/build/report.pdf`; the selected directory must be
new. Local builds leave the versioned PDF unchanged.

After a push to `main`, including a merge, the **Build LaTeX report** workflow
builds with TeX Live 2026 and commits the checked PDF to `docs/report/report.pdf`,
replacing the previous version. It also uploads `final-report` with the build
inputs and logs. A newer `main` revision prevents an older build from publishing.
The workflow needs repository write permission and branch rules that permit its
push. It uses `GITHUB_TOKEN`, whose pushes do not
[start another workflow run](https://docs.github.com/en/actions/how-tos/write-workflows/choose-when-workflows-run/trigger-a-workflow#triggering-a-workflow-from-a-workflow).

Commit source and checked assets on feature branches; CI updates the PDF on
`main`. Pull requests run CPU and saved-publication checks without building a PDF.

## Download the report

- **Latest PDF:** open [report.pdf](report.pdf) on the repository's `main` branch
  and use the download button. The versioned PDF has no artifact expiry; updates
  replace the same file, and earlier versions remain in Git history.
- **Build inputs and logs:** open **Actions > Build LaTeX report**, select a
  successful run, then download **final-report** under **Artifacts**. Unzip it
  and open `build/report.pdf`. This archive is retained for **30 days**.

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
