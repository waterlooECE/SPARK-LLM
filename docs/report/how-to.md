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

`publication-assets` reads the retained local evidence and publishes the generated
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

The output directory must be new. PDF and SVG figures are vectors; PNGs are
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
result charts. Their box widths do not represent measured time. Policy A is
blue and policy B orange. When colour represents repetition instead, R1 is blue,
R2 orange and R3 green, with different markers as a second visual cue. Categorical
batch widths also have distinct hues. Waterloo black and gold style the slides;
using gold for all measurements would make multiple data series hard to compare.

## Evidence and reproduction

The four benchmark cohorts contain 120 accepted runs. Earlier scalar checkpoints
overlap the main campaign and are not extra repetitions. The two audited inputs
in `data/length-scaling.json` and `data/completed-study.json` preserve their
existing validation contracts. `make report-data OUTPUT=results/report-inputs`
can reproduce those input records independently. Publication generation also
reads the separate execution-policy and workload-size evidence.

The [operating guide](../guides/reproducing-experiments.md) covers server access,
execution and collection. Saved source and configurations reproduce measured
conditions. The [evidence README](../../evidence/README.md) explains raw archives
and frozen analysis. No model, corpus cache or private `.env` is required to
regenerate the publication assets from that evidence.
