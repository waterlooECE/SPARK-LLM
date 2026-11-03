# Paper and figure reproduction

The maintained paper is [report.tex](report.tex). The presentation is in
[../presentation/](../presentation/README.md). Their figures and tables use the
same retained experiment records. The [evidence map](evidence-map.md) links
findings to configurations, original archive members and repetitions.

## Build the paper

Run from the repository root after `make setup`. Install TeX Live with
`latexmk`, `pdflatex` and `bibtex` on `PATH`.

```bash
make report
```

The paper is written to `docs/report/report.pdf`. Each build also saves a source
snapshot, logs, TeX versions and checksums under ignored `results/report-builds/`.
Compilation needs only Python's standard library and TeX, with no server settings,
GPU dependencies or Matplotlib. The builder checks asset hashes and rejects
unresolved citations, references and overflowing boxes.

PDF builds run after pushes to `main`, including merges. Pull requests receive
the CPU checks, without compiling or committing a PDF. Download `final-report`
from the successful **Build LaTeX report** workflow in GitHub Actions. CI uses
TeX Live 2026. Generated paper PDFs stay outside Git to avoid binary conflicts.
The source, bibliography, selected figures and their underlying data are tracked.

## Regenerate figures and tables

```bash
make publication-assets
make presentation
make check-publication
make report
```

`publication-assets` reads the checked compact inputs and retained CSV/JSON records,
then publishes the generated
`figures/`, `tables/` and shared `data/` as one checked set. Inspect and commit
those changes together with changes to their plotting source. It also keeps a
new output under `results/publication-assets/`. Set `OUTPUT` to choose a new
output directory. The command never starts inference or accesses a server.
Presentation authoring has its own local runtime setup described in the
[presentation guide](../presentation/README.md).

For a comparison that leaves tracked assets untouched:

```bash
.venv/bin/python scripts/render_report_figures.py --output results/figure-check
```

These commands work without the raw `.tar.gz` archives. The output directory must
be new. PDF and SVG figures are vectors; PNGs are
previews. The manifest binds every published figure, table and shared data file
to the evidence and rendering source. Compiling the paper uses these checked
assets rather than rerunning their plots.

## Figure and layout choices

The paper uses a single-column academic article layout, with an abstract,
related work, system design, experimental method, results, discussion and
conclusion. Wide paired plots and tables stay readable at the printed size.
A venue's submission template can determine a different column format.
The title identifies the research question; the author block gives the
university affiliation without project or course branding.

The main figures show measured paired effects and their individual repetitions,
with reference lines for zero saving or unit speedup. Native worker tails and
the K=3 control qualify the fixed-K result. Batching gains appear alongside
changed-output evidence. Strong scaling and weak scaling retain different
baselines. Source-length distributions, raw batching times and full variation
plots provide supporting detail in the appendix.

Implementation diagrams explain the execution rules before the presentation's
result charts. Their box widths do not represent measured time. Policy comparisons use
blue for policy A and orange for B. Presentation bars use contrasting green
shades, as described in the presentation guide. When colour represents repetition,
R1 is blue, R2 orange and R3 green, with different markers as a second visual cue.
Batch widths use a light-to-dark sage-green sequence, with thin white separators
between stacked segments. Stronger colours remain useful for thin lines and
small markers. Architecture boxes use pale grey, blue and peach fills.
The slides use near-black text and a thin gold top strip. Dark secondary hues distinguish measured
series on white. ECDFs use solid curves with contrasting colours and sparse
markers in the paper. Dense strong-scaling views label every policy/repetition
combination and use blue/orange policy median lines. The slide legend uses two rows to
keep the policy/repetition key clear of the axes.

## Evidence and reproduction

The original five benchmark cohorts contain 129 accepted runs. A separate
[chunk-size cohort](../../evidence/chunk-size-benchmark/README.md) adds 27
accepted runs and retains its failed/deferred cell. The separate
[input-shape benchmark](../../evidence/input-shape-benchmark/README.md) adds nine,
bringing the total to 165 accepted runs across seven cohorts. The earlier
84-, 120-, 129- and 156-run records retain their original scopes.

Earlier scalar checkpoints overlap the main campaign and are not extra
repetitions. The two audited inputs
in `data/length-scaling.json` and `data/completed-study.json` preserve their
existing validation contracts. `make report-data OUTPUT=results/report-inputs`
can reproduce those input records independently. Publication generation also
reads the separate execution-policy, workload-size and compute-placement evidence.

The `input-shape-comparison` figure, `tables/input-shape-comparison.tex` and
`data/input_shape_data.json` use all nine input-shape runs and retain their
inconclusive changed-text decisions. Its compact original receipts are separate
from the historical 129-run input register. The
[input-shape guide](../guides/input-volume.md#retained-calibration-and-offline-review)
also gives the frozen-export, quality-scoring and benchmark-review commands.

The checked inputs in `evidence/publication-inputs/` retain frozen plans and
workload layouts, with original per-attempt configurations and timing receipts.
They also retain stopping counts and partial-batch membership derived from the
principal/natural traces. Native task timelines preserve driver-clock launch and
finish bounds from the saved metrics. The generated `data/diagnostics_data.json`
retains the run selection and counts; `data/weak_execution_data.json` retains
the declared weak-scaling pairs with the execution-phase ratios.

The [operating guide](../guides/reproducing-experiments.md) covers server access,
execution and collection. Saved source and configurations reproduce measured
conditions. The [evidence README](../../evidence/README.md) explains raw archives
and frozen analysis. No model, corpus cache, private `.env` or raw archive is
required to regenerate the publication assets.

To independently rebuild the compact inputs, place the six source archives and
their `.sha256` companions at the paths listed in
[`manifest.json`](../../evidence/publication-inputs/manifest.json), then run:

```bash
make prepare-publication-inputs OUTPUT=results/compact-input-check
diff -r evidence/publication-inputs results/compact-input-check
```

Preparation verifies every archive and bundled file before retaining selected
original member text and deriving the trace diagnostics. The manifest records
archive/member identities and the preparation source hashes. A source change can
change the manifest even when both data payloads match. Routine builds verify
the compact files and retained analysis; they do not repeat raw-trace validation
or rescore summaries. Those operations use the separate archive-based commands
in the [evidence guide](../../evidence/README.md).
