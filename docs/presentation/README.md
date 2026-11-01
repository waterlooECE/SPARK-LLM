# Research presentation

[presentation.pptx](presentation.pptx) is the maintained deck. It has 24 main
slides and 22 supporting slides. Charts have editable embedded workbooks;
comparison diagrams use native PowerPoint shapes. The [paper](../report/report.tex)
and [evidence map](../report/evidence-map.md) describe the same measurements.

The deck follows the Waterloo widescreen reference: a white background, black
and gold rule, Barlow Condensed headings and a Waterloo logo on the title slide.
Verdana keeps chart labels and body text readable. The supplied logo is used
unchanged. The font is included under its [SIL Open Font License](assets/OFL.txt).
Install `assets/BarlowCondensed-Bold.ttf` when editing on a machine without it.

The main sequence explains document ownership and the A/B layouts before showing
placement results. Tensor batching, independent chunks and workload scaling each
have a comparison diagram before their result charts. The K=3 control and changed
summary text remain visible because they limit broader performance claims.
Exact settings and the full diagnostic views belong in the supporting slides.

## Rebuild

The editable authoring source is
[build_presentation.mjs](../../scripts/build_presentation.mjs). It uses the
Artifact Tool presentation runtime, with no inference dependency. Configure its
installed paths once in the shell used for authoring:

```bash
export RUNTIME_NODE=/path/to/runtime/node
export RUNTIME_NODE_MODULES=/path/to/runtime/node_modules
export RUNTIME_PYTHON=/path/to/runtime/python3
export PRESENTATIONS_SKILL_DIR=/path/to/presentations
make presentation
```

`PRESENTATIONS_SKILL_DIR` supplies `container_tools/artifact_tool_utils.mjs`
and the package/layout validators. These are authoring dependencies; viewing
and editing the saved PowerPoint requires only a compatible presentation app.
The builder registers the bundled heading font for preview rendering, validates
a new candidate and copies the validated bytes to the maintained deck. Temporary
renders and validation receipts stay under ignored `results/presentation-build/`.

`make check-publication` uses the standard library to compare native chart values
with [chart data](data/chart-data.json), check source hashes and verify the
[evidence register](data/evidence-register.json). It does not rebuild the deck or
require the authoring runtime. Changes to plotted values should start with
`make publication-assets`; see the [paper build guide](../report/how-to.md).

Waterloo's [presentation templates](https://uwaterloo.ca/brand/downloads-and-resources/presentation-templates)
provide the design reference. Distinct categorical hues follow
[Matplotlib's guidance](https://matplotlib.org/stable/users/explain/colors/colormaps.html).
