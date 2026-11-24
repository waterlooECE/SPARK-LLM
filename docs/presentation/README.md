# Edit the presentation

Open [presentation.pptx](presentation.pptx) in PowerPoint or another compatible
presentation app. It is the maintained editable source, including native charts
and comparison diagrams. Use the [evidence map](../report/evidence-map.md) for
findings and their original measurements.

## Edit and check

1. Confirm the source measurements in the evidence map. If publication inputs
   changed, follow the [asset update procedure](../guides/result-exports.md#regenerate-the-selected-publication-assets)
   first.
2. Edit the saved deck. Keep chart workbooks and labels consistent with
   [chart data](data/chart-data.json), and update the
   [slide manifest](data/slide-manifest.json) when slide ownership changes.
3. Refresh the derived register and check the saved deck:

   ```bash
   .venv/bin/python scripts/check_publication.py --write-register
   make check-publication
   ```

4. Open the changed slides and inspect their labels, axes and layout before
   committing the deck and its changed data files together.

Run commands from your local repository root after
[local installation](../guides/install.md). The checker uses the
standard library and needs no presentation-authoring runtime. It verifies native
chart values, embedded worksheet cells, supporting tables and source hashes;
it does not render slides or
rebuild the deck.

## Rebuild

`make presentation` updates AF and Nebula result slides and selected supporting results using
[update_calibration_presentation.mjs](../../scripts/update_calibration_presentation.mjs).
It imports the maintained deck and preserves earlier native chart workbooks.
Numeric chart caches use 15 significant digits for Excel compatibility; original
full-precision measurements remain in the evidence records.
It is not a generator for the complete talk; edit the remaining slides in the
saved PowerPoint.

The updater applies the presentation's median and observed-range design with
`scripts/update_publication_chart_design.py`. Summarized charts keep the
original run values in their editable workbooks and use additional cells for
the displayed medians and whiskers. The register retains individual runs, and
the checker verifies the displayed coordinates and whisker bounds.

The matched model comparison presents 1.5B, 7B and 14B together. The editable
P01–P06 charts cover job time, paired speedup, generated work, reserved GPU
memory, reference overlap and final token-cap hits. P07 shows representative
endpoints for each model. All seven assets use the
[checked shared comparison](../report/data/nebula_14b_data.json).
Use `scripts/update_nebula_14b_presentation.mjs NEW_BUILD_DIRECTORY` with the
authoring runtime below for a candidate deck and its slide manifest.

P08–P11 show estimated generation TFLOP/s and estimated arithmetic per job
for the same three models across batch widths and scalar chunk sizes. The
[shared chart data](../report/data/nebula_flop_data.json) retain the medians
and observed ranges. Pass `--flops-only` to update just these two slides.

The [trace analysis](../../evidence/nebula-trace-analysis-three-models/README.md) adds two
main-talk slides on report latency, batch fill and scalar work, plus two
supporting slides on generated work and unique generation timers. Native
T01–T11 charts use [shared trace data](../report/data/trace_analysis_data.json)
from the 99 accepted jobs. The source-length panels use bin medians and common
axes. The paper also shows report quartiles. Report latency can overlap across
in-flight reports. Relative output preservation is inconclusive for all models.

After regenerating selected assets, update only this part of the deck with
`scripts/update_trace_presentation.mjs` using the authoring environment below.
The full `make presentation` updater also includes these slides. Both routes
preserve prior chart workbooks, validate a candidate and retain its renders.

The reviewed Experiment 9 related-work comparison adds two main-talk slides,
"GPU batching in related experiments" and "Conclusions for the Nebula
experiment", plus a supporting references slide. The editable table and
speaker notes distinguish the four papers' hardware, baselines, batching
controls, clocks and retained versions. The Ifath/Haque reference uses the
full arXiv v1 rather than an asserted copy of the ACM article. Numerical
conclusions use the full matched E28 comparison and its E27 trace summaries.
The [comparison](../../research/experiment9-nebula/comparison.md),
[conclusions](../../research/experiment9-nebula/conclusions.md) and
[bibliography](../report/references.bib) retain the reviewed wording and sources.

The scripted updater requires an existing external authoring runtime containing
Node, `@oai/artifact-tool`, its matching Python environment and the presentation
validators. `make setup` does not install or locate these dependencies.
Configure their actual local paths:

```bash
export RUNTIME_NODE=/path/to/runtime/node
export RUNTIME_NODE_MODULES=/path/to/runtime/node_modules
export RUNTIME_PYTHON=/path/to/runtime/python3
export PRESENTATIONS_SKILL_DIR=/path/to/presentations
make presentation
make check-publication
```

With the same environment, a trace-only update is:

```bash
"$RUNTIME_NODE" scripts/update_trace_presentation.mjs
make check-publication
```

With the same environment, a related-work-only update is:

```bash
"$RUNTIME_NODE" scripts/update_related_work_presentation.mjs
make check-publication
```

The updater replaces its three owned slides, preserves existing native chart
workbooks and checks their source values. The full `make presentation` route
also recreates this group. Neither route needs the ignored downloaded PDFs;
the tracked research notes and report bibliography supply the source mapping.

`PRESENTATIONS_SKILL_DIR` must contain `container_tools/artifact_tool_utils.mjs`
and its package/layout validators. The updater reads
[data/style.json](data/style.json), validates and renders a candidate, then
replaces the maintained deck and refreshes its register. Inspect the renders
under ignored `results/presentation-build/` before committing.

Without that runtime, edit the tracked PowerPoint manually and use the checks
above. A clean checkout can open and check the saved deck; the repository does
not supply a standalone full-deck rebuild environment.

## CI and related builds

The [CPU CI workflow](../guides/testing.md#continuous-integration) checks the saved
presentation. It does not run the authoring updater or generate PowerPoint files.
The experiment runner also leaves the deck unchanged.

Use the [asset update procedure](../guides/result-exports.md#regenerate-the-selected-publication-assets)
for shared chart data and the [paper build guide](../report/how-to.md) for PDF
commands and CI artifacts.
