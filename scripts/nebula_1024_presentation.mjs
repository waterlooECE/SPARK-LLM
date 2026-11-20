import fs from "node:fs/promises";
import path from "node:path";

export async function addNebula1024Results({ presentation, manifest, order, root,
  Presentation, applyPresentationChartFont, style }) {
  const source = "docs/report/data/nebula_1024_data.json";
  const data = JSON.parse(await fs.readFile(path.join(root, source), "utf8"));
  const proto = presentation.toProto();
  const count = proto.slides.length;
  const mainCount = 27;
  for (let index = 0; index < 5; index++) {
    const slide = structuredClone(proto.slides[17]);
    slide.id = `nebula1024results${index}`;
    slide.index = count + index;
    proto.slides.push(slide);
  }
  let updated = Presentation.load(proto);
  const records = (await updated.inspect({ kind: "shape,textbox", maxChars: 1000000 }))
    .ndjson.split("\n").filter(Boolean).map(JSON.parse);

  function text(slide, value, top, options = {}) {
    const shape = slide.shapes.add({ geometry: "textbox", name: options.name ?? "nebula1024-caption",
      position: { left: options.left ?? 66, top, width: options.width ?? 1148,
        height: options.height ?? 56 }, fill: "none", line: { fill: "none", width: 0 } });
    shape.text = value;
    shape.text.style = { typeface: style.font_family, fontSize: options.size ?? 23,
      color: style.text_color, bold: options.bold ?? false, autoFit: "none", wrap: "square",
      verticalAlignment: "middle", insets: 0 };
  }

  function body(index, title, subtitle) {
    const shapes = records.filter(item => item.slideIndex === count + index);
    updated.delete(shapes.filter(item => !["slide-title", "slide-number"].includes(item.name)
      && item.position?.top !== 0).map(item => item.id));
    updated.resolve(shapes.find(item => item.name === "slide-title").id).text = title;
    const slide = updated.slides.items[count + index];
    text(slide, subtitle, 140, { name: `nebula1024-results-${index}`, height: 54 });
    slide.speakerNotes.text = `E24. Source: ${source}; evidence/nebula-input-shape-1024/analysis.json, receipts.json and quality-review/. Campaign ${data.campaign_id}. Thirty-three successful runs, eleven conditions, three paired timings on the same 500 reports. Qwen2.5-1.5B-Instruct FP16/SDPA on one RTX PRO 6000 Blackwell Max-Q GPU. Output cap 1024; merge source ceiling 31687; K=12; two reports in flight; scalar merges. All 45 declared output comparisons pass structural checks and change text. Preservation remains inconclusive; factual consistency is not established. Three timing repetitions within a condition have identical summary text and scores. Final-call stopping counts use one repetition per condition, not 1500 independent reports. Earlier 256-token evidence remains separate; its merge ceiling was 32000, so the cohort comparison does not isolate an output-cap effect.`;
    return slide;
  }

  function chart(slide, identifier, options = {}) {
    const input = data.charts[identifier];
    const result = slide.charts.add("scatter", {
      position: { left: options.left ?? 66, top: options.top ?? 230,
        width: options.width ?? 550, height: options.height ?? 335 },
      series: input.series.map((series, index) => {
        const color = series.arm === "batch" ? "#003599" : "#D93F00";
        return { name: series.name, xValues: series.xValues, values: series.values,
          line: { fill: color, width: 2, style: "solid" }, marker: { symbol: ["circle", "square", "triangle"][index % 3],
            size: 7, fill: color, line: { fill: color, width: 1, style: "solid" } } };
      }),
      hasLegend: false, scatterOptions: { style: "lineWithMarkers" },
      xAxis: { min: 0, max: 16, majorUnit: 4, numberFormatCode: "0",
        title: { text: options.xTitle ?? "Nominal source tokens / 2,048", textStyle: { fontSize: 21 } },
        textStyle: { fontSize: 21 }, majorGridlines: null },
      yAxis: { min: 0, max: options.max, majorUnit: options.step,
        numberFormatCode: options.format ?? "0",
        title: { text: options.yTitle ?? input.units, textStyle: { fontSize: 21 } },
        textStyle: { fontSize: 21 }, majorGridlines: { fill: "#DFDFDF", width: 1 } },
      chartFill: style.background_fill, plotAreaFill: style.background_fill,
      chartLine: { fill: "none", width: 0 }, plotAreaLine: { fill: "none", width: 0 },
    });
    applyPresentationChartFont(result, { fontFamily: style.font_family });
  }

  function table(slide, identifier, widths, options = {}) {
    const values = data.slide_tables[identifier];
    const result = slide.tables.add({ rows: values.length, columns: values[0].length,
      left: options.left ?? 66, top: options.top ?? 205,
      width: widths.reduce((a, b) => a + b, 0), height: options.height ?? 405,
      columnWidths: widths, values });
    result.borders.assign({ fill: style.table_grid_color, width: 1, style: "solid" });
    for (let row = 0; row < values.length; row++) {
      for (let column = 0; column < values[0].length; column++) {
        const cell = result.getCell(row, column);
        cell.fill = row === 0 ? style.table_heading_fill : style.background_fill;
        cell.text.style = { typeface: style.font_family, fontSize: options.size ?? 21,
          color: style.text_color, bold: row === 0, alignment: "left",
          verticalAlignment: "middle", wrap: "square" };
      }
    }
    result.cells.block({ row: 0, column: 0, rowCount: values.length, columnCount: values[0].length })
      .assign({ margins: { left: 10, right: 8, top: 4, bottom: 4 } });
  }

  let slide = body(0, "Input shape at the 1,024-token output cap",
    "Same 500 reports; three timings. Blue: short batches; orange: longer scalar chunks");
  chart(slide, "Q01", { max: 3000, step: 600, yTitle: "Source tokens/s" });
  chart(slide, "Q02", { left: 650, max: 300, step: 60, yTitle: "Generated tokens/s" });
  text(slide, "2,048 × 15: 1.450–1.465× paired speedup. 30,720 × 1: 3.290–3.325×.", 593,
    { height: 52, size: 25 });
  text(slide, "Long scalar generates 79.1% fewer tokens than baseline. All 45 comparisons change text; quality preservation remains inconclusive.", 651,
    { height: 53, size: 21 });

  slide = body(1, "Work and quality at the new operating point",
    "Separate 1.5B cohort; median of three timings; identical outputs within each condition");
  table(slide, "Q04", [210, 210, 245, 220, 263]);
  text(slide, "Width 15 changes 294/500 summaries; the longest scalar input changes 494/500. ROUGE-L measures reference overlap, not factual accuracy.", 631,
    { height: 65, size: 23 });

  slide = body(2, "Batch occupancy and paired job speedups",
    "1,024-token cohort. Blue: short batches; orange: longer scalar chunks");
  chart(slide, "Q03", { max: 16, step: 4, yTitle: "Mean chunk width", xTitle: "Requested chunk width" });
  chart(slide, "Q07", { left: 650, max: 4, step: 1, yTitle: "Baseline / candidate job time", format: "0.0" });
  text(slide, "Width 15: mean 9.36; 20.1% full batches. After EOS, 55.1% of chunk generation slots are inactive. These counters do not measure physical GPU idle time.", 608,
    { height: 80, size: 24 });

  slide = body(3, "Final-call stopping across output budgets",
    "Final planned calls, out of 500 reports; identical timing repetitions counted once");
  chart(slide, "Q08", { width: 615, max: 25, step: 5, yTitle: "Final calls reaching cap (%)" });
  text(slide, "Final calls reaching each cap", 205,
    { left: 725, width: 485, height: 45, size: 24 });
  table(slide, "Q06", [220, 130, 135], { left: 725, top: 270, height: 255, size: 23 });
  text(slide, "Blue: short batches; orange: long scalar. Cap hits are stopping outcomes, not confirmed defects or factual-error rates.", 596,
    { height: 62, size: 22 });
  text(slide, "The cohorts also change the merge ceiling (32,000 → 31,687). Their differences do not isolate the output-cap effect.", 657,
    { height: 45, size: 20 });

  slide = body(4, "Automated quality pilot on 24 reports",
    "LongDocFACTScore/BARTScore on the same 24 reports in each setting, at the 1,024-token cap");
  table(slide, "Q09", [310, 245, 285, 308], { top: 230, height: 210, size: 26 });
  text(slide, "Higher, less-negative scores indicate model-estimated source consistency. Small mean differences establish no quality ranking.", 470,
    { height: 78, size: 25 });
  text(slide, "24/63 unique evaluations truncate source embeddings. No BART context or target truncation occurs.", 565,
    { height: 65, size: 23 });
  text(slide, "All 72 pairs score successfully. No calibrated quality-pass threshold. Preservation remains inconclusive.", 640,
    { height: 56, size: 21 });
  slide.speakerNotes.text = `E25. Automated LongDocFACTScore/BARTScore pilot only. Source: ${source} automated_quality_pilot; evidence/nebula-quality-metric-1024/report.json, scores.csv, backend.json and manifest.json. Method: Bishop, Ananiadou and Xie (LREC-COLING 2024), https://aclanthology.org/2024.lrec-main.941/. Uniform sample without replacement, seed 852504, 24 of 500 evaluation reports, all three settings at the 1024-token output cap. R1 outputs only after verifying identical text across the three timing repetitions. All 72 memberships score successfully; 63 unique source/summary combinations share scores as appropriate. Paired changes subtract the same report's 2048x1 baseline. The metric averages each summary sentence's best BARTScore among three retrieved source contexts. Package 1.0.0, local CPU scoring outside benchmark timing. Source-embedding limit 128 tokens, BART limit 1024. Source-embedding truncation affects 24 unique evaluations, nine reports per setting. No summary embedding, BART source candidate or BART target is truncated. All observations remain included. No calibrated GovReport threshold, independent human validation, comprehensive content-coverage measurement, condition ranking or semantic-equivalence claim. This pilot contains no 256-token outputs. The frozen benchmark verdict stays inconclusive.`;

  const inventory = records.find(item => item.text?.startsWith("Ecetesla cohorts: 219 accepted timings."));
  if (!inventory) throw new Error("Missing accepted-run inventory");
  updated.resolve(inventory.id).text = "Ecetesla cohorts: 219 accepted timings. Two separate one-GPU Nebula cohorts add 66 jobs on the same 500 reports: 285 timings across ten cohorts. Calibration remains separate.";
  const scope = records.find(item => item.text?.startsWith("One benchmark model;")
    || item.text?.startsWith("Distributed placement: 1.5B"));
  if (!scope) throw new Error("Missing measured-scope limitation");
  updated.resolve(scope.id).text = "One benchmark model; earlier 16–48 reports and three 1,000-report draws\nNebula: separate 256- and 1,024-token cohorts on 500 reports\n7B benchmarks are not included in these findings";
  const contribution = records.find(item => item.text?.startsWith("Nebula: wider batches increase generated-token throughput"));
  if (!contribution) throw new Error("Missing input-shape conclusion");
  updated.resolve(contribution.id).text = "At the 1,024-token cap, width 15 gives 1.45–1.47× job speedup.\nLonger scalar chunks finish faster with less generated work.";
  const evidenceList = records.find(item => item.text?.startsWith("Principal     "));
  if (evidenceList) {
    updated.resolve(evidenceList.id).text = evidenceList.text + `\nNebula 1024  ${data.campaign_id}`;
    updated.resolve(evidenceList.id).position = { left: 66, top: 365, width: 1148, height: 245 };
  }
  const historical = records.find(item => item.text === "Short batches versus longer scalar chunks");
  if (historical) updated.resolve(historical.id).text = "Earlier 256-token input-shape cohort";
  const historicalRates = records.find(item => item.text === "Longer chunks finish jobs with less generated work");
  if (historicalRates) updated.resolve(historicalRates.id).text = "Earlier 256-token throughput measurements";

  const additions = [
    { title: "Input shape at the 1,024-token output cap", charts: ["Q01", "Q02"] },
    { title: "Work and quality at the new operating point", charts: [], native_table: "Q04" },
    { title: "Batch occupancy and paired job speedups", charts: ["Q03", "Q07"] },
    { title: "Final-call stopping across output budgets", charts: ["Q08"], native_table: "Q06" },
    { title: "Automated quality pilot on 24 reports", charts: [], native_table: "Q09", finding_ids: ["E25"] },
  ].map(item => ({ finding_ids: ["E24"], ...item, diagrams: [], evidence_sources: [source] }));
  const entries = [...manifest.slides, ...additions];
  const indices = [...Array(22).keys(), count, count + 1, count + 4,
    ...Array.from({ length: count - 22 }, (_, index) => index + 22), count + 2, count + 3];
  const final = updated.toProto();
  const previousSlides = final.slides;
  final.slides = indices.map((index, number) => ({ ...previousSlides[index], index: number }));
  updated = Presentation.load(final);
  manifest.slides = indices.map((index, number) => ({ ...entries[index], number: number + 1,
    section: number < mainCount ? "main" : "appendix" }));
  for (const [index, title] of [[20, "Earlier 256-token input-shape cohort"], [21, "Earlier 256-token throughput measurements"]]) {
    manifest.slides[index].title = title;
  }
  manifest.diagrams = manifest.diagrams.map(item => ({ ...item,
    slide: indices.indexOf(item.slide - 1) + 1 }));
  const labels = (await updated.inspect({ kind: "shape,textbox", maxChars: 1000000 }))
    .ndjson.split("\n").filter(Boolean).map(JSON.parse);
  for (const item of labels.filter(item => item.name === "slide-number")) {
    updated.resolve(item.id).text = item.slideIndex < mainCount ? String(item.slideIndex + 1) : `A${item.slideIndex - mainCount + 1}`;
  }
  const factual = labels.find(item => item.name === "slide-title" && item.text === "Accepted summaries contain factual errors");
  const caption = labels.find(item => item.name === "scientific-caption" && /appendix A\d+/i.test(item.text));
  if (factual && caption) updated.resolve(caption.id).text = caption.text.replace(/appendix A\d+/i, `appendix A${factual.slideIndex - mainCount + 1}`);
  return { presentation: updated, manifest, order: indices.map(index => index < order.length ? order[index] : 0) };
}
