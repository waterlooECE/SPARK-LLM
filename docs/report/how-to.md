# Build and reproduce the final report

The report describes the system and frozen FP16 study. The audited observations
in `data/length-scaling-r1.json` supply the first-repetition results. The record
retains source checksums and the observation count for each condition.
Complete benchmark exports can also be attached.
The [proposal](../proposal/proposal.md) defines the study scope and controls.

## Build the report

From the repository root, use Python 3.12 and a TeX Live installation with
`latexmk`, `pdflatex` and `bibtex` on `PATH`. The report uses the standard
`fontenc`, `lmodern`, `geometry`, `graphicx` and `hyperref` packages.
TeX Live 2026 is used by CI. A local
[TinyTeX installation](https://yihui.org/tinytex/faq/) can also provide these tools.
The build script uses only the Python standard library; GPU and plotting
dependencies are unnecessary for compilation.

```bash
.venv/bin/python scripts/build_report.py --output results/report
```

The output directory must be new. The PDF is `results/report/build/report.pdf`.
The build retains a source snapshot, input hashes, TeX tool versions, compiler
logs and the PDF checksum. It disables shell escape and fails on compilation
errors, unresolved references/citations or overflowing boxes. Inspect rendered
pages as well as the compiler log before sharing the PDF.

`report.tex` contains the system and method; `results.tex` holds the results
narrative and selected figure inclusions. Citation records
are shared with the proposal bibliography instead of duplicated. Generated
assets and build files stay under ignored `results/`, outside tracked source.
The workload table records the frozen manifests' source-only statistics and
planned chunk/merge calls. It is separate from measured performance exports.
The build checks the observation record before deriving its result tables and
numeric prose values. Those values are not maintained separately in LaTeX.
The report keeps the first repetition's scope explicit; it does not mark the
whole campaign complete. Selected raw evidence is retained under
[`evidence/`](../../evidence/README.md); working copies stay under `results/`.

## Attach measured results

Follow the [operating sequence](../guides/reproducing-experiments.md) to run a
frozen campaign, retain and verify its [result bundle](../guides/result-bundles.md),
and produce a fresh [analysis export](../guides/result-exports.md). Use the
dataset/model revisions and controls saved with that campaign. A source Git
commit alone may omit changes retained in its frozen source snapshot.

Attach exports by label when building:

```bash
.venv/bin/python scripts/build_report.py \
  --export principal=/absolute/path/to/principal-export \
  --export natural=/absolute/path/to/natural-export \
  --output results/report-with-results
```

Each export must be complete, have purpose `benchmark`, contain only successful
planned runs in its summary, and match its exporter file hashes. Calibration,
development, incomplete and altered exports are rejected. This check does not
replace the exporter's validation of the original raw campaign evidence.

The build copies tables, figures, plot data, summary and provenance into
`source/docs/report/generated/LABEL/`. It includes each conditions table with its
campaign ID and accepted/planned repetition counts. All other assets remain
available for selection without adding every diagnostic plot to the report.
Use the exact filenames listed in the export's `provenance.json`, for example
this figure from the principal template's high-variability batching comparison:

```tex
\begin{figure}[htbp]
  \centering
  \includegraphics[width=\linewidth]{generated/principal/figures/comparison-batching_interaction-high-batching.pdf}
  \caption{Change in the A/B job-time contrast with chunk batching.
    Points and ranges retain the paired observations described in the study.}
  \label{fig:high-batching}
\end{figure}
```

Add selected figure inclusions and interpretation to the tracked `results.tex`;
build with the same export labels. Keep scientific values in generated assets.
The full comparison table can be long; select the relevant comparisons or use
their figures rather than shrinking many pages into one unreadable table.
Retain run IDs, failed/excluded attempts and output/work differences in the
underlying export and campaign bundle. Complete timing runs and ROUGE-L scores
do not establish factual accuracy.

## Recompile a retained build

No original absolute input paths are needed after a build is copied:

```bash
cd /absolute/path/to/copied-report-build/source/docs/report
LC_ALL=C SOURCE_DATE_EPOCH=0 FORCE_SOURCE_DATE=1 latexmk -pdf -no-shell-escape \
  -file-line-error -halt-on-error -interaction=nonstopmode \
  -outdir=../../../recompiled report.tex
```

Use the epoch recorded in `build-manifest.json` if it differs from the default
zero. Match its TeX tool versions when checking reproducibility; different TeX
packages or platforms may change PDF bytes or pagination. Preserve the full
analysis exports and campaign bundles alongside the report build to reproduce
the scientific values, rather than only typesetting them again.

## Automatic build after merging

The [report workflow](../../.github/workflows/build-report.yml) runs after every
push to `main`, including merged pull requests. PDF compilation runs only on that
branch after the update reaches it. Pull requests still receive the CPU checks,
which do not compile the PDF. The report workflow runs its unit checks and
builds from versioned inputs using TeX Live 2026.

On GitHub, open **Actions**, select **Build LaTeX report**, then open the successful
run and download **final-report** under **Artifacts**. The archive contains
`build/report.pdf`, with the build logs and source snapshot. Artifacts are retained
for 30 days. The workflow does not commit generated files or fetch ignored
benchmark evidence. The report and presentation use the same validated result
exports.

## Verification

```bash
.venv/bin/python -m unittest tests.unit.test_report_build -v
```

Checks cover portable source/assets, unchanged inputs, result eligibility,
checksum failures, unsafe paths and output conflicts. The actual TeX build and
rendered-page inspection verify typesetting separately.
