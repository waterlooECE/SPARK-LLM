import fs from "node:fs/promises";
import path from "node:path";

export async function addModelComparison({ presentation, manifest, order, root,
  Presentation, applyPresentationChartFont, style }) {
  const source = "docs/report/data/model_comparison_data.json";
  const data = JSON.parse(await fs.readFile(path.join(root, source), "utf8"));
  const proto = presentation.toProto();
  const count = proto.slides.length;
  for (let index = 0; index < 4; index++) {
    const slide = structuredClone(proto.slides[17]);
    slide.id = `nebulamodelcomparison${index}`;
    slide.index = count + index;
    proto.slides.push(slide);
  }
  let updated = Presentation.load(proto);
  const records = (await updated.inspect({ kind: "shape,textbox", maxChars: 1000000 }))
    .ndjson.split("\n").filter(Boolean).map(JSON.parse);

  function text(slide, value, top, options = {}) {
    const shape = slide.shapes.add({ geometry: "textbox",
      name: options.name ?? "model-comparison-caption",
      position: { left: 66, top, width: 1148, height: options.height ?? 60 },
      fill: "none", line: { fill: "none", width: 0 } });
    shape.text = value;
    shape.text.style = { typeface: style.font_family, fontSize: options.size ?? 24,
      color: style.text_color, autoFit: "none", wrap: "square",
      verticalAlignment: "middle", insets: 0 };
  }

  function body(index, title, subtitle) {
    const shapes = records.filter(item => item.slideIndex === count + index);
    updated.delete(shapes.filter(item => !["slide-title", "slide-number"].includes(item.name)
      && item.position?.top !== 0).map(item => item.id));
    updated.resolve(shapes.find(item => item.name === "slide-title").id).text = title;
    const slide = updated.slides.items[count + index];
    text(slide, subtitle, 140, { name: `model-comparison-results-${index}`, height: 54 });
    slide.speakerNotes.text = `E26. Source: ${source}; evidence/nebula-model-comparison/comparison.json, original analysis input hashes, driver-phases.csv, quality-comparisons.csv, and both final-call stopping screens. Campaigns ${Object.values(data.campaign_ids).join(" and ")}. Same ordered 500 source/reference pairs, 11 shapes and 33 successful timings per model, physical GPU UUID GPU-7594cd02-558e-7301-e9fb-f2e0caee42ef, FP16/SDPA, K=12, two reports in flight, scalar merges, output cap 1024, merge-source ceiling 31687. All other frozen configuration fields match after removing model name and revision. Separate cohorts ran at different times; cross-model median ratios are descriptive and are not paired effects or an isolated parameter-count effect. Own-model speedups use the same repetition's 2048x1 baseline. All 45 output comparisons per model pass structural validation; quality remains inconclusive. Three timings repeat identical text and scores within each condition. Final-call stopping counts select one repetition per condition. Cap hits and ROUGE do not establish factual accuracy. The automated 24-report factuality pilot only covers 1.5B; it cannot rank these models. Peak reserved memory is allocator memory, distinct from sampled device usage. Generated work and summed inference durations are not additive driver phases. No new GPU inference was launched.`;
    return slide;
  }

  function chart(slide, identifier, options) {
    const input = data.charts[identifier];
    const result = slide.charts.add("scatter", {
      position: { left: options.left ?? 66, top: 225, width: 550, height: 335 },
      series: input.series.map(series => {
        const color = series.model === "1.5B" ? "#003599" : "#D93F00";
        return { name: series.name, xValues: series.xValues, values: series.values,
          line: { fill: color, width: 1.7, style: series.arm === "batch" ? "solid" : "dotted" },
          marker: { symbol: ["circle", "square", "triangle"][series.repetition - 1],
            size: 6, fill: series.arm === "batch" ? color : "#FFFFFF",
            line: { fill: color, width: 1, style: "solid" } } };
      }),
      hasLegend: false, scatterOptions: { style: "lineWithMarkers" },
      xAxis: { min: 0, max: 16, majorUnit: 4, numberFormatCode: "0",
        title: { text: "Width or source / 2,048", textStyle: { fontSize: 21 } },
        textStyle: { fontSize: 21 }, majorGridlines: null },
      yAxis: { min: options.min ?? 0, max: options.max, majorUnit: options.step,
        numberFormatCode: options.format ?? "0",
        title: { text: options.title, textStyle: { fontSize: 21 } },
        textStyle: { fontSize: 21 }, majorGridlines: { fill: "#DFDFDF", width: 1 } },
      chartFill: style.background_fill, plotAreaFill: style.background_fill,
      chartLine: { fill: "none", width: 0 }, plotAreaLine: { fill: "none", width: 0 },
    });
    applyPresentationChartFont(result, { fontFamily: style.font_family });
  }

  let slide = body(0, "Matched 1.5B and 7B model cohorts",
    "Same 500 reports, GPU and execution controls; separate timing cohorts; median job time");
  const values = data.slide_tables.M07;
  const table = slide.tables.add({ rows: values.length, columns: values[0].length,
    left: 66, top: 220, width: 1148, height: 330,
    columnWidths: [85, 175, 140, 215, 190, 175, 168], values });
  table.borders.assign({ fill: style.table_grid_color, width: 1, style: "solid" });
  for (let row = 0; row < values.length; row++) {
    for (let column = 0; column < values[0].length; column++) {
      const cell = table.getCell(row, column);
      cell.fill = row === 0 ? style.table_heading_fill : style.background_fill;
      cell.text.style = { typeface: style.font_family, fontSize: 20,
        color: style.text_color, bold: row === 0, alignment: "left",
        verticalAlignment: "middle", wrap: "square" };
    }
  }
  table.cells.block({ row: 0, column: 0, rowCount: values.length, columnCount: values[0].length })
    .assign({ margins: { left: 8, right: 6, top: 4, bottom: 4 } });
  text(slide, "7B takes 1.66–2.21× the 1.5B median time across matched conditions, despite generating fewer tokens.", 580);
  text(slide, "Separate cohort medians are descriptive. Architecture, generation lengths and execution dates differ; parameter count is not isolated.", 647, { size: 21 });

  slide = body(1, "Batching helps 7B more; 1.5B remains faster",
    "Blue: 1.5B; orange: 7B. Solid: short batches; dotted: longer scalar chunks. All timings");
  chart(slide, "M01", { max: 16000, step: 4000, title: "Complete-job time (s)" });
  chart(slide, "M02", { left: 650, max: 4, step: 1, format: "0.0", title: "Own-model job speedup" });
  text(slide, "Width 15: 1.450–1.465× for 1.5B; 1.754–1.756× for 7B. Width 12 → 15 reduces median time by only about 0.2%.", 592);
  text(slide, "Long scalar gives 3.290–3.325× and 3.146–3.152×, with 79.1% and 80.6% fewer generated tokens. These are changed-work comparisons.", 651, { size: 21 });

  slide = body(2, "Stopping outcomes and reference overlap differ",
    "Blue: 1.5B; orange: 7B. Solid: short batches; dotted: longer scalar chunks. Repeated text counted once");
  chart(slide, "M05", { min: 0.19, max: 0.22, step: 0.01, format: "0.00", title: "ROUGE-L F1" });
  chart(slide, "M06", { left: 650, max: 25, step: 5, title: "Final cap hits (%)" });
  text(slide, "7B baseline: 15/500 final cap hits versus 98/500 for 1.5B. At 30,720 tokens: 0/500 versus 35/500. 7B has lower ROUGE-L in all eleven conditions.", 592);
  text(slide, "Neither stopping flags nor ROUGE establishes factual accuracy. All 45 structural comparisons pass per model; preservation remains inconclusive.", 654, { size: 21 });

  slide = body(3, "Generated work and reserved GPU memory",
    "Blue: 1.5B; orange: 7B. Solid: short batches; dotted: longer scalar chunks. All timings");
  chart(slide, "M03", { max: 1300000, step: 260000, title: "Generated tokens" });
  chart(slide, "M04", { left: 650, max: 28, step: 7, title: "Peak reserved memory (GiB)" });
  text(slide, "At width 15 both models realize mean chunk width 9.36, with 20.1% full batches. EOS-inactive generation slots: 55.1% for 1.5B; 37.5% for 7B.", 592);
  text(slide, "Baseline reserve: 5.37 / 16.24 GiB. Width 15: 6.45 / 21.92 GiB. Inactive slots are not physical GPU idle time; memory is not sampled device usage.", 654, { size: 21 });

  const inventory = records.find(item => item.text?.startsWith("Ecetesla cohorts: 219 accepted timings."));
  updated.resolve(inventory.id).text = "Ecetesla cohorts: 219 accepted timings. Three single-GPU Nebula cohorts add 99 jobs on the same 500 reports: 318 timings across eleven cohorts. Calibration remains separate.";
  const scope = records.find(item => item.text?.includes("7B benchmarks are not included in these findings"));
  updated.resolve(scope.id).text = "Distributed placement: 1.5B on up to three RTX 3070 GPUs\nNebula: matched 1.5B / 7B input shapes on one GPU and 500 reports\nSeparate cohorts do not isolate architecture or parameter-count effects";
  const conclusion = records.find(item => item.text?.startsWith("At the 1,024-token cap, width 15 gives"));
  updated.resolve(conclusion.id).text = "Width 15: 1.45–1.47× speedup for 1.5B; 1.75–1.76× for 7B.\nLong scalar inputs are faster with less generated work; quality stays inconclusive.";
  const scalingScope = records.find(item => item.text?.startsWith("Strong scaling is sublinear"));
  updated.resolve(scalingScope.id).text = "Strong scaling is sublinear. Multi-GPU evidence covers 1.5B; the matched model comparison uses one GPU.";

  const titles = ["Matched 1.5B and 7B model cohorts", "Batching helps 7B more; 1.5B remains faster",
    "Stopping outcomes and reference overlap differ", "Generated work and reserved GPU memory"];
  const additions = titles.map((title, index) => ({ title, finding_ids: ["E26"],
    charts: [[], ["M01", "M02"], ["M05", "M06"], ["M03", "M04"]][index],
    diagrams: [], ...(index === 0 ? { native_table: "M07" } : {}), evidence_sources: [source] }));
  const entries = [...manifest.slides, ...additions];
  const indices = [...Array(25).keys(), count, count + 1, count + 2,
    ...Array.from({ length: count - 25 }, (_, index) => index + 25), count + 3];
  const final = updated.toProto();
  const oldSlides = final.slides;
  final.slides = indices.map((index, number) => ({ ...oldSlides[index], index: number }));
  updated = Presentation.load(final);
  manifest.slides = indices.map((index, number) => ({ ...entries[index], number: number + 1,
    section: number < 30 ? "main" : "appendix" }));
  manifest.diagrams = manifest.diagrams.map(item => ({ ...item,
    slide: indices.indexOf(item.slide - 1) + 1 }));
  const labels = (await updated.inspect({ kind: "shape,textbox", maxChars: 1000000 }))
    .ndjson.split("\n").filter(Boolean).map(JSON.parse);
  for (const label of labels.filter(item => item.name === "slide-number")) {
    updated.resolve(label.id).text = label.slideIndex < 30 ? String(label.slideIndex + 1) : `A${label.slideIndex - 29}`;
  }
  const factual = labels.find(item => item.name === "slide-title" && item.text === "Accepted summaries contain factual errors");
  const caption = labels.find(item => item.name === "scientific-caption" && /appendix A\d+/i.test(item.text));
  if (factual && caption) updated.resolve(caption.id).text = caption.text.replace(/appendix A\d+/i, `appendix A${factual.slideIndex - 29}`);
  return { presentation: updated, manifest, order: indices.map(index => index < order.length ? order[index] : 0) };
}
