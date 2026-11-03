# Research presentation

[presentation.pptx](presentation.pptx) is the maintained deck. It has 20 main
slides and 44 supporting slides. Charts have editable embedded workbooks;
comparison diagrams use native PowerPoint shapes. The [paper](../report/report.tex)
and [evidence map](../report/evidence-map.md) describe the same measurements.

The deck uses Arial and near-black text on white. A thin four-colour Waterloo
strip runs across the top, and the title slide uses the supplied Waterloo logo.
Table headings use warm gold. Green shades distinguish bar series, with white
separators in stacked bars. Line and dot charts use stronger, distinct colours
and different marker shapes.

The main sequence explains document ownership and the A/B layouts before showing
placement results, then introduces tensor batching with a comparison diagram.
The K=3 control and changed
summary text remain visible because they limit broader performance claims.
Supporting slides cover independent chunks, workload scaling and compute
placement, with diagrams before their results. The compute-placement comparison
explains its source-derived cost weights before showing fresh A/B/C paired
savings, raw runtimes and completion tails. Speedup and per-GPU completed-report
throughput are in the main talk, with three-GPU scaling efficiencies beside
the throughput view. A separate stopping table reports how often
selected final calls exhaust the generation budget without EOS.
An additional source/output comparison shows verified factual counterexamples;
these establish errors without estimating their prevalence or changing scores.

Supporting studies sit outside the main placement and batching narrative.
There is one maintained presentation.
Four supporting slides cover the separate 27-run chunk-size study, its batching
crossover and the unavailable
16,384-token width-two cell. They use checked
[shared data](../report/data/chunk_size_data.json) and original timing receipts.

The main evaluation distinguishes three timing repetitions per fixed layout
from study totals. The original cohorts contain 129 accepted runs; the separate
chunk-size study adds 27 and the input-shape study adds nine, for 165 in total.
Thirteen calibration timings remain outside that benchmark total.
The high-profile runtime view retains all six
times and labels each paired reduction. Independent-chunk effects use points
with exact paired seconds alongside them. Batching qualifications appear beside
the speedup chart, and the weak-scaling caption distinguishes fixed source-token
volume from generated work and merge demand.

The K=3 and K=12 comparisons use separate panels with a common time scale;
segments connect A/B only within a repetition and study stage. Physical batch
counts and mean requests per batch accompany the width distributions. The
independent-chunk diagnostic shows driver-observed chunk/merge intervals, with
complete-job times kept separate. Raw batching views join the two measured
widths within each repetition and use equal plotting areas.

## Rebuild

The maintained PowerPoint is the editable authoring source. The
[supporting-results updater](../../scripts/update_calibration_presentation.mjs) refreshes
the chunk-size table, calibration tables and repeated input-shape results from
checked publication data. It imports
the existing deck and preserves every earlier chart and embedded workbook.
Configure the local authoring runtime once:

```bash
export RUNTIME_NODE=/path/to/runtime/node
export RUNTIME_NODE_MODULES=/path/to/runtime/node_modules
export RUNTIME_PYTHON=/path/to/runtime/python3
export PRESENTATIONS_SKILL_DIR=/path/to/presentations
make presentation
```

`make presentation` refreshes these supporting results without recreating the
main talk or replacing its existing charts. Edit the earlier slides in
PowerPoint, keep their slide manifest and numerical source data consistent,
then run `make check-publication`.

`PRESENTATIONS_SKILL_DIR` supplies `container_tools/artifact_tool_utils.mjs`
and the package/layout validators. These are authoring dependencies; viewing
and editing the saved PowerPoint requires only a compatible presentation app.
The updater reads the [presentation style](data/style.json) for fonts and table
colours, inherits the top strip from the maintained deck, validates a new
candidate and copies the validated bytes to the maintained deck. Temporary
renders and validation receipts stay under ignored `results/presentation-build/`.

The build runs when `make presentation` is called. Experiment runners do not
rebuild the slides. CPU CI runs `make check-publication` on pushes and pull
requests to check the saved deck against its versioned evidence and source.
CI does not generate the PowerPoint, which requires the authoring runtime above.
The report PDF is built separately after pushes to `main` and uploaded as a
workflow artifact.

`make check-publication` uses the standard library to compare native chart values
with [chart data](data/chart-data.json), check native supporting table values and source hashes, and verify the
[evidence register](data/evidence-register.json). It does not rebuild the deck or
require the authoring runtime. Changes to plotted values should start with
`make publication-assets`; see the [paper build guide](../report/how-to.md).

Waterloo's [presentation templates](https://uwaterloo.ca/brand/downloads-and-resources/presentation-templates)
and [colour palette](https://uwaterloo.ca/brand/how-express-our-brand/colour)
provide the design reference. The presentation uses a custom palette inspired
by these colours. Native chart styles are retained in the editable PowerPoint;
the supporting-results updater preserves their chart XML and embedded workbooks.
The paper figures use the palette in
[`publication/style.py`](../../src/spark_llm_summarization/publication/style.py).

Strong scaling uses blue/orange policy median lines, with circles identifying A and
triangles identifying B. Its two-row legend groups repetitions by policy.
Coloured legend markers accompany dark labels. Thin median lines leave the
observations visible.
The variation views retain every observation within their axis limits. The
publication checker rejects explicit limits that hide measured values.

Three supporting slides report single-run input calibration on sixteen
reports and synthetic scalar capacity through 24,000 tokens. They use
[checked calibration data](../report/data/calibration_data.json). All observed
times and output-preservation qualifications remain visible. Capacity proofs
are distinct from natural-summary timings and do not add benchmark repetitions.

The final five supporting slides compare 2,000-token scalar chunks, width-sixteen
chunk batches and 32,000-token scalar chunks on the same 48 reports. Their diagram,
nine timings, paired ratios and work counts use
[checked input-shape data](../report/data/input_shape_data.json).
All nine declared output comparisons pass structural checks but change text;
output preservation remains inconclusive. The larger scalar input changes the
processing graph and generated work, so the timing ratios do not establish
equivalent-work or quality-preserving acceleration. The final table reports
complete-job reports/s, generated tokens/s and reports per allocated GPU-hour
as medians with the three observed values' ranges. Source-token throughput is
also retained in the shared data. These rates include startup and preparation;
they are separate from GPU-kernel throughput.

ECDFs use solid curves with contrasting colours; paper figures also use sparse
markers at actual measured coordinates. Their legends sit outside the plotting
areas. The updater applies these selected styles while preserving original
chart caches, formulas and embedded workbooks.
