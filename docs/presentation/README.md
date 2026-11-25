# Edit the presentation

[The main PowerPoint](presentation.pptx) is the maintained reference deck.
[The team-authored PowerPoint](presentation-human.pptx) is edited separately.
The [evidence map](../report/evidence-map.md) links results to their measured
inputs, and the [report](../report/report.pdf) explains the baselines and
limitations.

## Edit and check

1. Confirm the measurements in the evidence map. When the selected data
   change, follow [publication asset regeneration](../guides/result-exports.md#regenerate-the-selected-publication-assets).
2. Edit the saved deck in PowerPoint or a compatible app. Preserve the chart
   workbooks and keep their values consistent with [chart data](data/chart-data.json).
   Update the [slide manifest](data/slide-manifest.json) when the slide order,
   chart owners or evidence references change.
3. Refresh the derived evidence register and run the publication check:

   ```bash
   .venv/bin/python scripts/check_publication.py --write-register
   make check-publication
   ```

4. Open the changed slides and inspect labels, axes, ranges and layout.

The checker compares native chart coordinates and worksheet cells with the
checked data. It also checks tables, supporting input hashes and slide
ownership. Rendering is a separate check.

## Present in a browser

The **Build human presentation** workflow exports the team-authored PowerPoint
after each push to `main`, including merges. You can also start it from Actions.
Download the **human-presentation** artifact, extract it, and open `index.html`
in a browser. The HTML works offline as a single file and embeds each
widescreen slide at 4K (3840 × 2160 pixels).
Use the slide picker, arrow keys, and **F** for full screen. When scripting is
disabled, scroll through the slides.

The artifact includes the PDF for sharing or printing. The browser deck shows
rendered slides. Use the PowerPoint for presenter notes and animations.

To build the same preview locally, install LibreOffice Impress and Poppler
with `soffice` and `pdftoppm` on your PATH, then run:

```bash
python3 scripts/export_presentation_html.py --output results/presentation-html
```

## Optional updates for individual results

The supporting scripts under `scripts/` update individual result groups.
Use [the trace updater](../../scripts/update_trace_presentation.mjs),
[related-work updater](../../scripts/update_related_work_presentation.mjs)
or [matched-model updater](../../scripts/update_nebula_14b_presentation.mjs)
when their respective data change. Keep a candidate deck and review it before
replacing the maintained copy. The current deck has no full-deck generator.

The updater environment requires Node, `@oai/artifact-tool`, Python and the
presentation validators. Set `RUNTIME_NODE`, `RUNTIME_NODE_MODULES`,
`RUNTIME_PYTHON` and `PRESENTATIONS_SKILL_DIR` to their installed paths.
`PRESENTATIONS_SKILL_DIR` supplies `container_tools/artifact_tool_utils.mjs`
and the package and layout validators. The CPU publication check requires
the normal repository environment and works without the authoring runtime.
