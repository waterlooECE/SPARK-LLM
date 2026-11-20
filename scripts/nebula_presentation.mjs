import fs from "node:fs/promises";
import path from "node:path";

export async function addNebulaResults({ presentation, manifest, order, root,
  Presentation, applyPresentationChartFont, style }) {
  const data = JSON.parse(await fs.readFile(path.join(root, "docs/report/data/nebula_data.json"), "utf8"));
  const proto = presentation.toProto();
  const count = proto.slides.length;
  for (let index = 0; index < 5; index++) {
    const slide = structuredClone(proto.slides[17]);
    slide.id = `nebularesults${index}`;
    slide.index = count + index;
    proto.slides.push(slide);
  }

  let updated = Presentation.load(proto);
  const records = (await updated.inspect({ kind: "shape,textbox", maxChars: 1000000 }))
    .ndjson.split("\n").filter(Boolean).map(JSON.parse);

  function text(slide, value, top, options = {}) {
    const shape = slide.shapes.add({ geometry: "textbox", name: options.name ?? "nebula-caption",
      position: { left: options.left ?? 66, top, width: options.width ?? 1148,
        height: options.height ?? 52 }, fill: "none", line: { fill: "none", width: 0 } });
    shape.text = value;
    shape.text.style = { typeface: style.font_family, fontSize: options.size ?? 23,
      color: style.text_color, bold: options.bold ?? false, autoFit: "none", wrap: "square",
      alignment: options.align ?? "left", verticalAlignment: "middle", insets: 0 };
  }

  function body(index, title, subtitle) {
    const shapes = records.filter(record => record.slideIndex === count + index);
    updated.delete(shapes.filter(shape => !["slide-title", "slide-number"].includes(shape.name)
      && shape.position?.top !== 0).map(shape => shape.id));
    updated.resolve(shapes.find(shape => shape.name === "slide-title").id).text = title;
    const slide = updated.slides.items[count + index];
    text(slide, subtitle, 140, { name: `nebula-results-${index}`, size: 23, height: 52 });
    slide.speakerNotes.text = `Source: evidence/nebula-input-shape/analysis.json and receipts.json; campaign ${data.campaign_id}. All 33 accepted runs and 45 declared output comparisons are retained. Three timings use the same 500 reports, not independent workload samples. One RTX PRO 6000 Blackwell Max-Q GPU; Qwen2.5-1.5B-Instruct FP16/SDPA. No raw cross-hardware speedup is claimed. Output preservation is inconclusive; ROUGE is reference overlap, not factual accuracy.`;
    return slide;
  }

  function table(slide, values, widths, options = {}) {
    const result = slide.tables.add({ rows: values.length, columns: values[0].length,
      left: options.left ?? 66, top: options.top ?? 205, width: widths.reduce((a, b) => a + b, 0),
      height: options.height ?? 365, columnWidths: widths, values });
    result.borders.assign({ fill: style.table_grid_color, width: 1, style: "solid" });
    for (let row = 0; row < values.length; row++) {
      for (let column = 0; column < values[0].length; column++) {
        const cell = result.getCell(row, column);
        cell.fill = row === 0 ? style.table_heading_fill : style.background_fill;
        cell.text.style = { typeface: style.font_family, fontSize: options.size ?? 23,
          color: style.text_color, bold: row === 0, alignment: "left",
          verticalAlignment: "middle", wrap: "square" };
      }
    }
    result.cells.block({ row: 0, column: 0, rowCount: values.length, columnCount: values[0].length })
      .assign({ margins: { left: 10, right: 8, top: 4, bottom: 4 } });
  }

  function chart(slide, identifier, options = {}) {
    const source = data.charts[identifier];
    const result = slide.charts.add("scatter", {
      position: { left: options.left ?? 66, top: options.top ?? 230,
        width: options.width ?? 550, height: options.height ?? 335 },
      series: source.series.map((series, index) => {
        const color = series.arm === "batch" ? "#003599" : "#D93F00";
        return { name: series.name, xValues: series.xValues, values: series.values,
          line: { fill: color, width: 2, style: "solid" },
          marker: { symbol: ["circle", "square", "triangle"][index % 3], size: 7,
            fill: color, line: { fill: color, width: 1, style: "solid" } } };
      }),
      hasLegend: false, scatterOptions: { style: "lineWithMarkers" },
      xAxis: { min: 0, max: 16, majorUnit: 4, numberFormatCode: "0",
        title: { text: options.xTitle ?? "Nominal source tokens / 2,048", textStyle: { fontSize: 21 } },
        textStyle: { fontSize: 21 }, majorGridlines: null },
      yAxis: { min: 0, max: options.max, majorUnit: options.step, numberFormatCode: "0",
        title: { text: options.yTitle ?? source.units, textStyle: { fontSize: 21 } },
        textStyle: { fontSize: 21 }, majorGridlines: { fill: "#DFDFDF", width: 1 } },
      chartFill: style.background_fill, plotAreaFill: style.background_fill,
      chartLine: { fill: "none", width: 0 }, plotAreaLine: { fill: "none", width: 0 },
    });
    applyPresentationChartFont(result, { fontFamily: style.font_family });
  }

  let slide = body(0, "Short batches versus longer scalar chunks",
    "500 fixed natural reports; one Nebula GPU; eleven conditions × three timings");
  table(slide, data.slide_tables.B05, [250, 290], { height: 365 });
  text(slide, "Short arm: 2,048 source tokens per chunk\nLong arm: one chunk request per call", 217,
    { left: 660, width: 535, height: 100, size: 26 });
  text(slide, "Qwen2.5-1.5B-Instruct; FP16\nB placement; K=12; two reports in flight\nScalar merges; 256-token output cap", 335,
    { left: 660, width: 535, height: 132, size: 25 });
  text(slide, "The arms share 2,048 × 1. Equal nominal source tokens do not hold generated work or summary quality constant.", 603,
    { height: 72, size: 25 });

  slide = body(1, "Longer chunks finish jobs with less generated work",
    "Complete-job rates. Blue: short batches; orange: long scalar. Circle/square/triangle: R1/R2/R3");
  chart(slide, "B01", { max: 5000, step: 1000, yTitle: "Source tokens/s" });
  chart(slide, "B02", { left: 650, max: 400, step: 100, yTitle: "Generated tokens/s" });
  text(slide, "2,048 × 15: 2.264–2.285× speedup. 30,720 × 1: 3.785–3.829×, with 82% fewer generated tokens.", 599,
    { height: 52, size: 24 });
  text(slide, "All 45 output pairs change text; preservation is inconclusive. Same GPU and reports throughout; no cross-machine speedup or GPU-count scaling claim.", 657,
    { height: 45, size: 20 });
  slide.speakerNotes.text += " Within-condition job-time CV is 0.11–0.53%; tightly grouped repetitions overlap in the charts. All rates retain complete-job time as their denominator.";

  slide = body(2, "The FIFO window limits realized batch width",
    "One GPU; two reports in flight; chunk batches only; merges stay scalar");
  chart(slide, "B03", { width: 620, max: 16, step: 4, xTitle: "Requested chunk width" });
  text(slide, "Requested width 15 → mean 9.36\nOnly 20.1% of chunk batches are full\n8.87% padded input slots", 237,
    { left: 740, width: 462, height: 155, size: 26 });
  text(slide, "Width 12 → 15 reduces paired job time\nby 2.18–2.77%. Peak reserved memory\nis 6.45 GiB at width 15.", 416,
    { left: 740, width: 462, height: 145, size: 25 });
  text(slide, "Sampled mean GPU utilization is 92.7–93.1% at width 15. High utilization does not imply full batches; memory alone does not explain the remaining limit.", 624,
    { height: 70, size: 23 });

  slide = body(3, "Nebula work and quality measurements",
    "Job time is the median of three timings; each condition repeats identical text");
  table(slide, data.slide_tables.B04, [210, 210, 245, 220, 263], { height: 405, size: 21 });
  text(slide, "Widening changes 210–238 of 500 summaries; larger chunks change 494. ROUGE-L measures reference overlap, not factual accuracy or equivalence.", 629,
    { height: 63, size: 23 });

  slide = body(4, "Output budget and unfinished summaries",
    "24 disjoint reports per pilot, with both models on one Nebula GPU");
  text(slide, "Final summaries reaching the output cap, out of 24", 195,
    { height: 40, size: 24 });
  table(slide, data.slide_tables.B06, [140, 350, 210, 210, 238],
    { top: 245, height: 315, size: 24 });
  text(slide, "Selected common cap: 1,024 tokens. All tested maximum requests fit.", 578,
    { height: 44, size: 25, bold: true });
  text(slide, "ROUGE-L falls in five of six comparisons with 512. Larger caps still allow repeated or false statements.", 636,
    { height: 65, size: 23 });
  slide.speakerNotes.text = "E23. Sources: evidence/nebula-output-budget/comparison.json, cases.json and manifest.json. Eighteen single-timing pilots cover the same 24 disjoint reports under both pinned models and three input shapes. Final cap counts are stopping outcomes, not unfinished-output or factual-error rates. The 1024-token screen uses a 31,687-token merge-source ceiling and fan-in 30, versus fan-in 62 at 512. Higher ROUGE-L is not the selection criterion: five of six means decline against 512. Inspected outputs show resolved endings, remaining capped clauses and an erroneous repeated CIG funding claim. These examples do not estimate defect prevalence. Budget selection reduces clipping without claiming factual accuracy or a repeated timing effect. The completed 500-report benchmark retains its 256-token budget and original measurements.";

  const inventory = records.find(item => item.name === "scientific-caption"
    && item.text?.startsWith("Earlier cohorts: 165 accepted timings."));
  if (!inventory) throw new Error("Missing the accepted-run inventory caption");
  updated.resolve(inventory.id).text = "Ecetesla cohorts: 219 accepted timings. The separate one-GPU Nebula study adds 33 jobs on 500 reports: 252 timings across nine cohorts. Calibration timings remain separate.";

  const scope = records.find(item => item.text?.startsWith("One model; earlier 16–48-report"));
  if (!scope) throw new Error("Missing the measured-scope limitation");
  updated.resolve(scope.id).text = "One benchmark model; 16–48 reports and three 1,000-report draws\nInput shape: 500 reports on a different single GPU\n7B appears only in the 24-report budget calibration";

  const evidenceList = records.find(item => item.text?.startsWith("Principal     "));
  updated.resolve(evidenceList.id).text = evidenceList.text.split("\n").filter(line => !line.startsWith("Nebula")).join("\n") + `\nNebula       ${data.campaign_id}`;
  updated.resolve(evidenceList.id).position = { left: 66, top: 375, width: 1148, height: 230 };
  updated.resolve(evidenceList.id).text.style = { typeface: style.font_family,
    fontSize: 21, color: style.text_color, autoFit: "none", wrap: "square", insets: 0 };

  const contributionText = records.find(item => item.text?.startsWith("A controlled empirical comparison of established mechanisms,")
    || item.text?.startsWith("Nebula: wider batches increase generated-token throughput")
    || item.text?.startsWith("At the 1,024-token cap, width 15 gives")
    || item.text?.startsWith("Width 15: 1.45–1.47× speedup for 1.5B;"));
  const contribution = records.find(item => item.slideIndex === contributionText?.slideIndex
    && ["Contribution", "Input shape"].includes(item.text));
  if (!contribution || !contributionText) throw new Error("Missing the retained conclusion block");
  updated.resolve(contribution.id).text = "Input shape";
  updated.resolve(contributionText.id).text = "Nebula: wider batches increase generated-token throughput\nLonger chunks finish reports faster with less generated work.";

  const additions = [
    ["Short batches versus longer scalar chunks", [], "B05"],
    ["Longer chunks finish jobs with less generated work", ["B01", "B02"]],
    ["The FIFO window limits realized batch width", ["B03"]],
    ["Nebula work and quality measurements", [], "B04"],
    ["Output budget and unfinished summaries", [], "B06"],
  ].map(([title, charts, nativeTable]) => ({ title, charts, diagrams: [], finding_ids: [nativeTable === "B06" ? "E23" : "E22"],
    evidence_sources: ["docs/report/data/nebula_data.json"],
    ...(nativeTable ? { native_table: nativeTable } : {}) }));
  const indices = [...Array(20).keys(), count, count + 1,
    ...Array.from({ length: count - 20 }, (_, index) => index + 20), count + 2, count + 3, count + 4];
  const entries = [...manifest.slides, ...additions];
  const final = updated.toProto();
  const oldSlides = final.slides;
  final.slides = indices.map((index, number) => ({ ...oldSlides[index], index: number }));
  updated = Presentation.load(final);
  manifest.slides = indices.map((index, number) => ({ ...entries[index], number: number + 1,
    section: number < 24 ? "main" : "appendix" }));
  manifest.diagrams = manifest.diagrams.map(diagram => ({ ...diagram,
    slide: indices.indexOf(diagram.slide - 1) + 1 }));
  const labels = (await updated.inspect({ kind: "shape,textbox", maxChars: 1000000 }))
    .ndjson.split("\n").filter(Boolean).map(JSON.parse);
  for (const shape of labels.filter(item => item.name === "slide-number")) {
    updated.resolve(shape.id).text = shape.slideIndex < 24 ? String(shape.slideIndex + 1)
      : `A${shape.slideIndex - 23}`;
  }
  const factual = labels.find(item => item.name === "slide-title"
    && item.text === "Accepted summaries contain factual errors");
  const caption = labels.find(item => item.name === "scientific-caption"
    && /appendix A\d+/i.test(item.text));
  if (factual && caption) {
    updated.resolve(caption.id).text = caption.text.replace(/appendix A\d+/i,
      `appendix A${factual.slideIndex - 23}`);
  }
  return { presentation: updated, manifest,
    order: indices.map(index => index < order.length ? order[index] : 0) };
}
