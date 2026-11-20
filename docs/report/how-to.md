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

## Build the team-authored paper

Use a full TeX Live installation, which includes
[IEEEtran](https://ctan.org/pkg/ieeetran) and the fonts for its conference style.
The team writes in [report-human.tex](report-human.tex). The build makes the
reference report's checked figures, tables and bibliography available.
Build a local preview from the repository root:

```bash
make report-human
```

Open `results/report-human-preview/build/report-human.pdf`. A successful build
replaces this preview and records the inputs, logs and checksums. For a
separate build, run `make report-human OUTPUT=results/my-team-report` and open
`results/my-team-report/build/report-human.pdf`. The selected directory must be
new.

## Download the reports

After a push to `main`, including a merge, the **Build LaTeX report** workflow
compiles both sources with TeX Live 2026 and uploads successful builds with
their inputs and logs. It commits the checked PDFs from those builds together
when both succeed. If one build fails, the successful PDF can still publish.
A newer `main` revision prevents older builds from publishing. The workflow
needs repository write permission and branch rules that permit its push. It
uses `GITHUB_TOKEN`, whose pushes do not
[start another workflow run](https://docs.github.com/en/actions/how-tos/write-workflows/choose-when-workflows-run/trigger-a-workflow#triggering-a-workflow-from-a-workflow).

| Paper | PDF on `main` | Actions artifact |
|---|---|---|
| Reference | `docs/report/report.pdf` | `final-report` |
| Team-authored | `docs/report/report-human.pdf` | `team-report` |

For logs and inputs, open **Actions > Build LaTeX report**, select the relevant
run and download the available artifact. The archive contains the PDF under
`build/` and is retained for **30 days**. The latest published PDFs are
available on `main` and previous versions are in Git history.

Commit source and checked assets on feature branches. Pull requests run CPU
and saved-publication checks. The PDFs build on `main`.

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
