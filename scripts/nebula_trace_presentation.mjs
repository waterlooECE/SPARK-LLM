import fs from "node:fs/promises";
import path from "node:path";

import { isNebulaRelatedWorkComparison } from "./nebula_related_work_presentation.mjs";

export async function addTraceAnalysis({ presentation, manifest, order, root,
  Presentation, applyPresentationChartFont, style }) {
  const source = "docs/report/data/trace_analysis_data.json";
  const data = JSON.parse(await fs.readFile(path.join(root, source), "utf8"));
  const original = presentation.toProto();
  const keep = manifest.slides.map((slide, index) => ({ slide, index }))
    .filter(item => !item.slide.charts.some(identifier => /^T\d\d$/.test(identifier)));
  const entries = keep.map(item => item.slide);
  let sourceOrder = keep.map(item => order[item.index]);
  original.slides = keep.map((item, index) => ({ ...original.slides[item.index], index }));
  const template = entries.findIndex(slide => slide.title === "Interpreting the complete-job effects");
  if (template < 0) throw new Error("The existing trace-slide template is missing");
  const count = original.slides.length;
  for (let index = 0; index < 4; index++) {
    const slide = structuredClone(original.slides[template]);
    slide.id = `nebulatraceanalysis${index}`;
    slide.index = count + index;
    original.slides.push(slide);
  }
  let updated = Presentation.load(original);
  const records = (await updated.inspect({ kind: "shape,textbox", maxChars: 1000000 }))
    .ndjson.split("\n").filter(Boolean).map(JSON.parse);
  const notes = [
    "E27. Source: " + source + " and evidence/nebula-trace-analysis-three-models/manifest.json.",
    "297 trace files from 99 accepted 1.5B, 7B and 14B jobs on the same 500 reports.",
    "Logical calls, dependencies, batch membership, timers and token counts reconcile with accepted results.",
    "Three repetitions are collapsed per report and condition. Each source-length rank bin has 50 reports.",
    "Report elapsed times use the same worker clock and task. In-flight reports can overlap.",
    "Each unique tensor batch contributes one generation timer. Timers exclude loading and orchestration.",
    "Generated tokens include intermediate chunk and merge outputs. Relative output preservation was inconclusive for all models.",
  ].join(" ");

  function text(slide, value, top, size = 23, height = 58) {
    const shape = slide.shapes.add({ geometry: "textbox", name: "trace-analysis-caption",
      position: { left: 66, top, width: 1148, height },
      fill: "none", line: { fill: "none", width: 0, style: "solid" } });
    shape.text = value;
    shape.text.style = { typeface: style.font_family, fontSize: size,
      color: style.text_color, autoFit: "none", wrap: "square",
      verticalAlignment: "middle", insets: 0 };
  }

  function body(index, title, subtitle) {
    const shapes = records.filter(item => item.slideIndex === count + index);
    updated.delete(shapes.filter(item => !["slide-title", "slide-number"].includes(item.name)
      && item.position?.top !== 0).map(item => item.id));
    updated.resolve(shapes.find(item => item.name === "slide-title").id).text = title;
    const slide = updated.slides.items[count + index];
    text(slide, subtitle, 140, 22, 55);
    slide.speakerNotes.text = notes;
    return slide;
  }

  function chart(slide, identifier, { left = 66, width = 550, maximum, step, yTitle, timer = false }) {
    const input = data.charts[identifier];
    const compact = width < 450;
    const fontSize = compact ? 16 : 20;
    const chunkSweep = timer || identifier === "T03" || identifier === "T04";
    const shape = slide.charts.add(timer ? "bar" : "scatter", {
      position: { left, top: 210, width, height: 355 },
      title: input.title, titlePlacement: "aboveChart",
      titleTextStyle: { fontSize: compact ? 20 : 23, bold: true },
      categories: input.categories,
      series: input.series.map(series => ({ name: series.name, values: series.values,
        ...(series.xValues ? { xValues: series.xValues } : {}), fill: series.color,
        line: { fill: timer ? "none" : series.color, width: timer ? 0 : 2,
          style: series.dotted ? "dotted" : "solid" },
        ...(timer ? {} : { marker: { symbol: "circle", size: compact ? 5 : 6,
          fill: series.color, line: { fill: series.color, width: 1, style: "solid" } } }) })),
      hasLegend: false,
      ...(timer ? { barOptions: { direction: "column", grouping: "stacked", gapWidth: 70, overlap: 100 } }
        : { scatterOptions: { style: "lineWithMarkers" } }),
      xAxis: { ...(timer ? {} : { min: 0, max: chunkSweep ? 16 : 30,
        majorUnit: chunkSweep ? 4 : 10 }),
        numberFormatCode: "0", textStyle: { fontSize }, majorGridlines: null,
        title: { text: chunkSweep ? "Requested chunk width" : "Source tokens (thousands)",
          textStyle: { fontSize } } },
      yAxis: { min: 0, max: maximum, majorUnit: step, numberFormatCode: "0",
        title: { text: yTitle, textStyle: { fontSize } },
        textStyle: { fontSize }, majorGridlines: { fill: "#DFDFDF", width: 1, style: "solid" } },
      chartFill: style.background_fill, plotAreaFill: style.background_fill,
      chartLine: { fill: "none", width: 0, style: "solid" },
      plotAreaLine: { fill: "none", width: 0, style: "solid" },
    });
    applyPresentationChartFont(shape, { fontFamily: style.font_family });
  }

  function chartRow(slide, identifiers, options) {
    for (const [index, identifier] of identifiers.entries()) {
      chart(slide, identifier, { ...options, left: 66 + 385 * index, width: 374 });
    }
  }

  let slide = body(0, "Source length and report latency",
    "Blue: 2,048 × 1; orange: 2,048 × 15; green: 30,720 × 1. Medians in 50-report source bins");
  chartRow(slide, ["T01", "T02", "T09"], { maximum: 150, step: 50, yTitle: "Report time (s)" });
  text(slide, "Width 15 gives larger paired report-latency gains for longer sources in all three models.", 588);
  text(slide, "Three timings per report. Report intervals can overlap because two reports are in flight.", 649, 21);

  slide = body(1, "Batch fill and scalar generation work",
    "Left: gray requested, blue observed across all models. Right: blue 1.5B, orange 7B, green 14B");
  chart(slide, "T03", { maximum: 16, step: 4, yTitle: "Chunk calls per tensor batch" });
  chart(slide, "T04", { left: 650, maximum: 60, step: 15, yTitle: "Generation timer share (%)" });
  text(slide, "At width 15, the mean is 9.36 calls per batch and 20.1% of batches are full in all three models.", 588);
  text(slide, "Scalar merge shares at width 15 are 37.8% for 1.5B, 45.5% for 7B and 36.1% for 14B.", 649, 21);

  slide = body(2, "Source length and generated work",
    "Blue: 2,048 × 1; orange: 2,048 × 15; green: 30,720 × 1. Medians in 50-report source bins");
  chartRow(slide, ["T05", "T06", "T10"], { maximum: 6, step: 2, yTitle: "Generated tokens (thousands)" });
  text(slide, "Long scalar input reduces total generated work by 79.1%, 80.6% and 83.1% for 1.5B, 7B and 14B.", 588);
  text(slide, "Counts include intermediate calls. Reports needing merges fall from 494 to 14 out of 500.", 649, 21);

  slide = body(3, "Unique chunk and scalar-merge generation timers",
    "Blue shows chunk batches. Gold shows scalar merges. Each tensor batch contributes one timer.");
  chartRow(slide, ["T07", "T08", "T11"], { maximum: 350, step: 70, yTitle: "Generation timers (min)", timer: true });
  text(slide, "Chunk generation timers fall as batches widen. Scalar merge timers move less.", 588);
  text(slide, "Bars are medians across three timings. Generation timers exclude loading and orchestration.", 649, 21);

  const titles = ["Source length and report latency", "Batch fill and scalar generation work",
    "Source length and generated work", "Unique chunk and scalar-merge generation timers"];
  const additions = titles.map((title, index) => ({ title, finding_ids: ["E27"],
    charts: [["T01", "T02", "T09"], ["T03", "T04"], ["T05", "T06", "T10"], ["T07", "T08", "T11"]][index],
    diagrams: [], evidence_sources: [source] }));
  const related = entries.findIndex(item => isNebulaRelatedWorkComparison(item.title));
  const insertion = related >= 0 ? related : entries.findIndex(item => item.title === "Limitations and follow-up questions");
  if (insertion < 0) throw new Error("The main talk's limitations boundary is missing");
  const indices = [...Array(insertion).keys(), count, count + 1,
    ...Array.from({ length: count - insertion }, (_, index) => insertion + index), count + 2, count + 3];
  const proto = updated.toProto();
  proto.slides = indices.map((index, number) => ({ ...proto.slides[index], index: number }));
  updated = Presentation.load(proto);
  const allEntries = [...entries, ...additions];
  const mainCount = entries.filter(item => item.section === "main").length + 2;
  const oldNumbers = new Map(keep.map((item, index) => [item.slide.number, index]));
  manifest.slides = indices.map((index, number) => ({ ...allEntries[index],
    number: number + 1, section: number < mainCount ? "main" : "appendix" }));
  manifest.diagrams = manifest.diagrams.map(item => ({ ...item,
    slide: indices.indexOf(oldNumbers.get(item.slide)) + 1 }));
  sourceOrder = [...sourceOrder, 0, 0, 0, 0];

  const labels = (await updated.inspect({ kind: "shape,textbox", maxChars: 1000000 }))
    .ndjson.split("\n").filter(Boolean).map(JSON.parse);
  for (const label of labels.filter(item => item.name === "slide-number")) {
    updated.resolve(label.id).text = label.slideIndex < mainCount
      ? String(label.slideIndex + 1) : `A${label.slideIndex - mainCount + 1}`;
  }
  const conclusion = labels.find(item => item.text?.startsWith("Strong scaling is sublinear"));
  if (!conclusion) throw new Error("The existing conclusion scope note is missing");
  updated.resolve(conclusion.id).text = "Strong scaling is sublinear; multi-GPU evidence covers 1.5B. Single-GPU trace associations do not establish causes or equivalent output quality.";
  return { presentation: updated, manifest, order: indices.map(index => sourceOrder[index]) };
}
