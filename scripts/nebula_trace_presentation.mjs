import fs from "node:fs/promises";
import path from "node:path";

export async function addTraceAnalysis({ presentation, manifest, order, root,
  Presentation, applyPresentationChartFont, style }) {
  const source = "docs/report/data/trace_analysis_data.json";
  const data = JSON.parse(await fs.readFile(path.join(root, source), "utf8"));
  const original = presentation.toProto();
  const keep = manifest.slides.map((slide, index) => ({ slide, index }))
    .filter(item => !item.slide.finding_ids?.includes("E27"));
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
  const notes = `E27. Source: ${source}; evidence/nebula-trace-analysis/manifest.json, analysis.json, report-medians.csv, length-strata.csv, length-bins.csv, batch-runs.csv and batch-widths.csv. This reuses the 66 accepted 1.5B/7B jobs and 500 ordered reports from E26, adding no benchmark observations. 198 raw traces and 974 used input files were checked; all logical calls, dependencies, batch membership and token/call totals reconcile against accepted results. Three timing repetitions are collapsed per model/condition/report before describing source length. Source-only thirds contain 166, 167 and 167 reports; ten source-only rank bins contain 50 reports each, using document ID tie breaks. Native source-length charts show bin medians, without the report figure's quartile bands; no confidence intervals or significance claims are supplied. Report elapsed time is worker document_started to document_completed on the same process/task clock, excluding initialization and pre-admission delay. Two in-flight reports can overlap, so report latencies are not additive job time. Within-model report-latency ratios pair the same report and repetition before taking medians. Each tensor batch contributes once to generation timers; scalar merges are separate. Model.generate timers exclude loading and orchestration and are not complete-job wall time. EOS-inactive slots are logical counters, not physical device idle time. Relationships describe the fixed FIFO and two-report policy, not isolated causal scheduling effects. Changed calls, generated lengths and graph topology prevent a fixed-work throughput interpretation. Fewer cap hits or changed ROUGE cannot establish factual correctness, coverage, complete endings, equivalence or an overall model-quality ranking. Both original quality-preservation verdicts remain inconclusive; matched source-grounded review is separate and has not been completed. No server connection or inference was performed for this analysis.`;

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

  function chart(slide, identifier, { left = 66, maximum, step, yTitle, timer = false }) {
    const input = data.charts[identifier];
    const shape = slide.charts.add(timer ? "bar" : "scatter", {
      position: { left, top: 210, width: 550, height: 355 },
      title: input.title, titlePlacement: "aboveChart",
      titleTextStyle: { fontSize: 23, bold: true },
      categories: input.categories,
      series: input.series.map(series => ({ name: series.name, values: series.values,
        ...(series.xValues ? { xValues: series.xValues } : {}), fill: series.color,
        line: { fill: timer ? "none" : series.color, width: timer ? 0 : 2,
          style: series.dotted ? "dotted" : "solid" },
        ...(timer ? {} : { marker: { symbol: "circle", size: 6,
          fill: series.color, line: { fill: series.color, width: 1, style: "solid" } } }) })),
      hasLegend: timer,
      ...(timer ? { legend: { position: "bottom", overlay: false,
        textStyle: { fontSize: 18 } },
      barOptions: { direction: "column", grouping: "stacked", gapWidth: 70, overlap: 100 } }
        : { scatterOptions: { style: "lineWithMarkers" } }),
      xAxis: { ...(timer ? {} : { min: 0, max: identifier === "T03" || identifier === "T04" ? 16 : 30,
        majorUnit: identifier === "T03" || identifier === "T04" ? 4 : 10 }),
        numberFormatCode: "0", textStyle: { fontSize: 20 }, majorGridlines: null,
        title: { text: timer || identifier === "T03" || identifier === "T04"
          ? "Requested chunk width" : "Source tokens (thousands)", textStyle: { fontSize: 20 } } },
      yAxis: { min: 0, max: maximum, majorUnit: step, numberFormatCode: "0",
        title: { text: yTitle, textStyle: { fontSize: 20 } },
        textStyle: { fontSize: 20 }, majorGridlines: { fill: "#DFDFDF", width: 1, style: "solid" } },
      chartFill: style.background_fill, plotAreaFill: style.background_fill,
      chartLine: { fill: "none", width: 0, style: "solid" },
      plotAreaLine: { fill: "none", width: 0, style: "solid" },
    });
    applyPresentationChartFont(shape, { fontFamily: style.font_family });
  }

  let slide = body(0, "Source length and report latency",
    "Blue: 2,048 × 1; orange: 2,048 × 15; green: 30,720 × 1. Medians in 50-report source bins");
  chart(slide, "T01", { maximum: 60, step: 20, yTitle: "Report elapsed time (s)" });
  chart(slide, "T02", { left: 650, maximum: 120, step: 40, yTitle: "Report elapsed time (s)" });
  text(slide, "Width 15, shortest → longest source third: paired report-latency ratios 1.44 → 1.58× for 1.5B; 1.72 → 1.91× for 7B.", 588);
  text(slide, "Three timings collapsed per report. Report intervals overlap; these ratios are not job speedups. Source-length associations are descriptive.", 649, 21);

  slide = body(1, "Batch fill and scalar generation work",
    "Left: gray requested, blue observed in both models. Right: blue 1.5B, orange 7B. Condition medians");
  chart(slide, "T03", { maximum: 16, step: 4, yTitle: "Chunk calls per tensor batch" });
  chart(slide, "T04", { left: 650, maximum: 60, step: 15, yTitle: "Generation timer share (%)" });
  text(slide, "Requested width 15 averages 9.36 calls per batch; 20.1% are full. Scalar merges account for 37.8% / 45.5% of generation timers.", 588);
  text(slide, "These counters are consistent with diminishing batching gains, without proving a cause. Faster execution has not established equivalent output quality.", 649, 21);

  slide = body(2, "Source length and generated work",
    "Blue: 2,048 × 1; orange: 2,048 × 15; green: 30,720 × 1. Medians in 50-report source bins");
  chart(slide, "T05", { maximum: 7, step: 1, yTitle: "Generated tokens (thousands)" });
  chart(slide, "T06", { left: 650, maximum: 6, step: 1, yTitle: "Generated tokens (thousands)" });
  text(slide, "Long scalar input reduces reports needing merges from 494/500 to 14/500; total generated tokens fall by 79.1% / 80.6%.", 588);
  text(slide, "Counts include intermediate chunk and merge outputs. The shorter jobs execute a different graph; factuality and coverage remain unresolved.", 649, 21);

  slide = body(3, "Unique chunk and scalar-merge generation timers",
    "Each shared tensor batch is counted once; bars show condition medians across three timings");
  chart(slide, "T07", { maximum: 140, step: 35, yTitle: "model.generate timers (min)", timer: true });
  chart(slide, "T08", { left: 650, maximum: 280, step: 70, yTitle: "model.generate timers (min)", timer: true });
  text(slide, "Chunk generation decreases as batches widen; scalar merge timers remain roughly constant. Both contribute to the measured job's work.", 588);
  text(slide, "Timers exclude loading and orchestration. Logical EOS-inactive slots do not measure GPU idle time; the original quality verdicts remain inconclusive.", 649, 21);

  const titles = ["Source length and report latency", "Batch fill and scalar generation work",
    "Source length and generated work", "Unique chunk and scalar-merge generation timers"];
  const additions = titles.map((title, index) => ({ title, finding_ids: ["E27"],
    charts: [["T01", "T02"], ["T03", "T04"], ["T05", "T06"], ["T07", "T08"]][index],
    diagrams: [], evidence_sources: [source] }));
  const insertion = entries.findIndex(item => item.title === "Limitations and follow-up questions");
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
