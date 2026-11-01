import fs from "node:fs/promises";
import { createRequire } from "node:module";
import { createHash } from "node:crypto";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const directory = path.join(root, "docs/presentation");
const buildDirectory = path.join(root, process.env.PRESENTATION_BUILD_DIR ?? "results/presentation-build", String(Date.now()));
const reportDirectory = path.join(root, "docs/report/data");
const runtimeModules = process.env.RUNTIME_NODE_MODULES;
if (!runtimeModules) throw new Error("Set RUNTIME_NODE_MODULES to the bundled runtime");

const skill = process.env.PRESENTATIONS_SKILL_DIR;
if (!skill || !process.env.RUNTIME_PYTHON) {
  throw new Error("Set PRESENTATIONS_SKILL_DIR and RUNTIME_PYTHON for presentation authoring");
}
const { Presentation, PresentationFile } = await import(pathToFileURL(
  path.join(runtimeModules, "@oai/artifact-tool/dist/artifact_tool.mjs"),
));
const { applyPresentationChartFont, finalizePresentation } = await import(pathToFileURL(
  path.join(skill, "container_tools/artifact_tool_utils.mjs"),
));
const data = JSON.parse(await fs.readFile(path.join(reportDirectory, "chart_data.json"), "utf8"));
const reportData = JSON.parse(await fs.readFile(path.join(reportDirectory, "report_data.json"), "utf8"));
const study = JSON.parse(await fs.readFile(path.join(root, "evidence/full-study/study.json"), "utf8"));
const additions = JSON.parse(await fs.readFile(path.join(reportDirectory, "comparison_data.json"), "utf8"));
Object.assign(data.charts, additions.charts);
const workloadScaling = JSON.parse(await fs.readFile(path.join(reportDirectory, "workload_scaling_data.json"), "utf8"));
Object.assign(data.charts, workloadScaling.charts);
data.source_sha256[workloadScaling.source] = workloadScaling.source_sha256;
const rerunReview = JSON.parse(await fs.readFile(path.join(reportDirectory, "rerun_review_data.json"), "utf8"));
data.tables.rerun_review = rerunReview.table;
data.source_sha256[rerunReview.source] = rerunReview.source_sha256;
const version = "publication";
const addedTitles = { N01: "Paired batching speedup", N02: "Placement-by-batching interaction", N03: "Actual chunk batch widths", N06: "Measured source lengths", N07: "Low", N08: "High", N09: "Natural" };
for (const [id, spec] of Object.entries(additions.charts)) {
  spec.title = addedTitles[id] ?? id;
  spec.units = ["N01"].includes(id) ? "speedup ratio" : ["N02"].includes(id) ? "seconds" : "fraction";
}
for (const profile of ["low", "moderate", "high"]) {
  const source = data.charts.N04;
  const indices = source.categories.map((name, index) => name.startsWith(profile + "-") ? index : -1).filter(index => index >= 0);
  data.charts["V" + profile] = { ...source, title: profile[0].toUpperCase() + profile.slice(1),
    source_runs: source.source_runs.filter(reference => reference.run_id.includes("-" + profile + "-")),
    categories: indices.map(index => source.categories[index].replace(profile + "-", "").replace("-p", "/").replace("-b1", "").toUpperCase()),
    series: source.series.map(series => ({ ...series, values: indices.map(index => series.values[index]) })) };
}
for (const [id, natural] of [["Vcontrols", false], ["Vnatural", true]]) {
  const source = data.charts.N05;
  const indices = source.categories.map((name, index) => name.startsWith("natural-") === natural ? index : -1).filter(index => index >= 0);
  data.charts[id] = { ...source, title: natural ? "Natural" : "K control and batching",
    source_runs: source.source_runs.filter(reference => reference.run_id.includes("-natural-") === natural),
    categories: indices.map(index => source.categories[index].replace("natural-", "").replace("high-", "H ").replace("low-", "L ").replace("-p3-bhigh", " w4").replace("-p3-b1", " w1").replace("-p3-kp", " K3").toUpperCase()),
    series: source.series.map(series => ({ ...series, values: indices.map(index => series.values[index]) })) };
}
for (const [id, reference] of [["N01", 1], ["N02", 0]]) {
  data.charts[id].series.push({ name: id === "N01" ? "No speedup" : "No interaction", values: data.charts[id].categories.map(() => reference), kind: "reference" });
}
const font = "Verdana";
const headingFont = "Barlow Condensed";
const requireRuntime = createRequire(path.join(runtimeModules, "@oai/artifact-tool/package.json"));
const { FontLibrary } = requireRuntime("skia-canvas");
FontLibrary.use(headingFont, path.join(directory, "assets/BarlowCondensed-Bold.ttf"));
const palette = JSON.parse(await fs.readFile(path.join(reportDirectory, "style.json"), "utf8"));
const layouts = JSON.parse(await fs.readFile(path.join(reportDirectory, "layouts.json"), "utf8"));
const logoBytes = new Uint8Array(await fs.readFile(path.join(directory, "assets/waterloo-logo.png")));
let appendixStarted = false;
const color = {
  ink: "#111111", muted: "#4D4D4D", grid: "#DEDEDE", blue: "#0072B2",
  orange: "#D55E00", green: "#009E73", lightBlue: "#56B4E9",
  lightOrange: "#E69F00", white: "#FFFFFF", pale: "#F2F5F7",
};
const repetitionColors = palette.repetitions;
const presentation = Presentation.create({ slideSize: { width: 1280, height: 720 } });
presentation.theme.defaultFont = font;
const slideRecords = [];
const diagramRecords = [];
const tableOwners = [];
const chartOwners = new Set();

function text(slide, content, x, y, width, height, size = 26, options = {}) {
  const shape = slide.shapes.add({
    geometry: "textbox", name: options.name ?? content.slice(0, 50),
    position: { left: x, top: y, width, height }, fill: "none",
    line: { fill: "none", width: 0 },
  });
  shape.text = content;
  shape.text.style = {
    typeface: options.heading ? headingFont : font, fontSize: size, color: options.color ?? color.ink,
    bold: options.bold ?? false, alignment: options.align ?? "left",
    verticalAlignment: "middle", autoFit: "none", wrap: "square", insets: 0,
  };
  return shape;
}

function newSlide(title, options = {}) {
  const slide = presentation.slides.add();
  slide.background.fill = color.white;
  const number = presentation.slides.items.length;
  brandRule(slide);
  text(slide, title, 64, 34, 1152, 112, 44, { bold: true, heading: true, name: "slide-title" });
  if (options.subtitle) text(slide, options.subtitle, 66, 145, 1148, 54, 25, { color: color.muted });
  text(slide, String(number), 1170, 680, 46, 22, 17, { color: color.muted, align: "right", name: "slide-number" });
  slideRecords.push({ number, title, section: appendixStarted ? "appendix" : "main", charts: [], diagrams: [] });
  return slide;
}

function caption(slide, content) {
  return text(slide, content, 66, 613, 1148, 58, 21, { color: color.muted, name: "scientific-caption" });
}

function notes(slide, content, identifiers = []) {
  slideRecords.at(-1).finding_ids = [...new Set(content.match(/\bE\d{2}\b/g) ?? [])];
  const chartSources = identifiers.map(id => {
    const chart = data.charts[id];
    return `${id}. ${chart.title}. Formula: ${chart.formula}. ` +
      `Evidence: ${chart.original_source ? JSON.stringify(chart.original_source) : "evidence/full-study/study.json or evidence/execution-policy/stage-diagnostics.json"}. ` +
      `Run IDs: ${chart.source_runs.map(r => `${r.campaign_id}/${r.run_id}`).join(", ")}.`;
  });
  slide.speakerNotes.text = [content, ...chartSources].join("\n\n");
}

function line(slide, x1, y1, x2, y2, stroke = color.grid, width = 1.5) {
  return slide.shapes.add({
    geometry: "line", position: { left: x1, top: y1, width: x2 - x1, height: y2 - y1 },
    fill: "none", line: { fill: stroke, width, style: "solid" },
  });
}

function processBox(slide, label, x, y, width, height, options = {}) {
  const shape = slide.shapes.add({
    geometry: "rect", name: label,
    position: { left: x, top: y, width, height },
    fill: options.fill ?? color.pale,
    line: { fill: options.stroke ?? color.muted, width: 1.4, style: "solid" },
  });
  shape.text = label;
  shape.text.style = {
    typeface: font, fontSize: options.size ?? 25, color: color.ink,
    bold: options.bold ?? false, alignment: "center", verticalAlignment: "middle",
    autoFit: "none", wrap: "square", insets: 12,
  };
  return shape;
}

function connect(slide, source, target, options = {}) {
  return slide.shapes.connect(source, target, {
    kind: "straight", fromSide: options.from ?? "right", toSide: options.to ?? "left",
    line: { fill: color.muted, width: 2, style: "solid" },
    tail: { type: "triangle", width: "sm", length: "sm" },
  });
}

function diagram(slide, identifier, description) {
  slideRecords.at(-1).diagrams.push(identifier);
  diagramRecords.push({ identifier, slide: slideRecords.length, description,
    source: "Frozen plans, assignments and implementation in retained campaign archives. Exact sources are cited in the slide notes. Box dimensions do not encode time." });
}

function table(slide, values, widths, options = {}) {
  const result = slide.tables.add({
    rows: values.length, columns: values[0].length,
    left: options.x ?? 66, top: options.y ?? 207, width: options.width ?? 1148,
    height: options.height ?? (values.length * 48), columnWidths: widths, values,
  });
  result.borders.assign({ fill: color.grid, width: 1, style: "solid" });
  for (let row = 0; row < values.length; row++) {
    for (let column = 0; column < values[0].length; column++) {
      const cell = result.getCell(row, column);
      cell.fill = row === 0 ? color.ink : color.white;
      cell.text.style = {
        typeface: font, fontSize: options.size ?? 24,
        color: row === 0 ? color.white : color.ink, bold: row === 0,
        alignment: "left", verticalAlignment: "middle", wrap: "square",
      };
    }
  }
  result.cells.block({ row: 0, column: 0, rowCount: values.length, columnCount: values[0].length }).assign({
    margins: { left: 12, right: 10, top: options.verticalMargin ?? 8, bottom: options.verticalMargin ?? 8 },
  });
  tableOwners.push(slideRecords.length);
  return result;
}

function chart(slide, identifier, options = {}) {
  const spec = data.charts[identifier];
  const markerSymbols = ["circle", "square", "triangle"];
  const series = spec.series.map((original, index) => {
    const policyColor = original.policy === "equal_count" ? color.blue : color.orange;
    let fill = options.colors?.[index] ?? [color.blue, color.orange, color.green, "#CC79A7", "#E69F00", "#56B4E9"][index % 6];
    let stroke = { fill, width: 2.6, style: "solid" };
    let marker = { symbol: markerSymbols[index % 3], size: 8, fill };
    if (options.repetitionColors) fill = repetitionColors[index % 3];
    if (original.kind === "repetition") {
      const paletteForPolicy = original.policy === "equal_count"
        ? ["#56B4E9", "#009E73", "#CC79A7"] : ["#E69F00", "#882255", "#332288"];
      const repetitionIndex = Number(original.name.match(/R([123])/)?.[1] ?? 1) - 1;
      fill = options.repetitionColors ? repetitionColors[repetitionIndex] : paletteForPolicy[repetitionIndex];
      stroke = { fill: "none", width: 0, style: "solid" };
      marker = { symbol: markerSymbols[repetitionIndex], size: 7, fill };
    } else if (original.kind === "median") {
      fill = options.repetitionColors ? "#111111" : policyColor;
      stroke = { fill, width: 3.3, style: "solid" };
      marker = { symbol: "circle", size: 7, fill };
    } else if (original.kind === "reference") {
      fill = "#939BA3";
      stroke = { fill, width: 1.2, style: "dotted" };
      marker = { symbol: "none", size: 3, fill };
    } else {
      stroke = { fill: options.markersOnly ? "none" : fill, width: options.markersOnly ? 0 : 2.3, style: "solid" };
      marker.fill = fill;
    }
    if (options.policyMarkers && original.policy) {
      marker.symbol = original.kind === "median" ? "diamond" : original.policy === "equal_count" ? "circle" : "triangle";
    }
    const workbookValues = original.values.map(value => Number(value.toPrecision(15)));
    if (options.categorical) {
      stroke = { fill: "none", width: 0, style: "solid" };
      if (original.kind === "median") marker = { symbol: "diamond", size: 9, fill };
    }
    if (options.ecdf) marker = { symbol: "none", size: 2, fill };
    return { name: original.name, values: workbookValues, ...(original.xValues ? { xValues: original.xValues.map(value => Number(value.toPrecision(15))) } : {}), fill, line: stroke, marker, smooth: false };
  });
  const result = slide.charts.add(options.type ?? "bar", {
    position: { left: options.x ?? 66, top: options.y ?? 208, width: options.width ?? 1148, height: options.height ?? 380 },
    categories: spec.categories, series, hasLegend: options.legend ?? true,
    legend: { position: "bottom", overlay: false, textStyle: { fontSize: options.legendSize ?? 22, fill: color.muted } },
    barOptions: { direction: "column", grouping: options.stacked ? "stacked" : "clustered", gapWidth: options.gap ?? 100, overlap: options.stacked ? 100 : 0 },
    lineOptions: { grouping: "standard", smooth: false },
    scatterOptions: { style: options.ecdf ? "line" : "marker" },
    xAxis: {
      min: options.xMin, max: options.xMax, majorUnit: options.xMajor, numberFormatCode: options.xFormat,
      crossesAt: options.ecdf ? options.min : undefined, tickLabelPosition: "low",
      title: options.xTitle ? { text: options.xTitle, textStyle: { fontSize: 23, fill: color.ink } } : undefined,
      textStyle: { fontSize: options.labelSize ?? 22, fill: color.muted },
      tickLabelPosition: "low", line: { fill: color.muted, width: 1.1, style: "solid" },
      majorGridlines: null,
    },
    yAxis: {
      crossesAt: options.ecdf ? options.xMin : undefined, tickLabelPosition: "low",
      title: options.yTitle ? { text: options.yTitle, textStyle: { fontSize: 23, fill: color.ink } } : undefined,
      min: options.min ?? 0, max: options.max, majorUnit: options.majorUnit,
      numberFormatCode: options.format ?? "0",
      textStyle: { fontSize: options.labelSize ?? 22, fill: color.muted },
      line: { fill: "none", width: 0 },
      majorGridlines: { fill: color.grid, width: 1, style: "solid" },
    },
    dataLabels: {
      showValue: options.labels ?? false, position: "outEnd",
      numberFormatCode: options.labelFormat ?? options.format ?? "0.0",
      textStyle: { fontSize: 23, fill: color.ink },
    },
    chartFill: color.white, plotAreaFill: color.white,
    chartLine: { fill: "none", width: 0 }, plotAreaLine: { fill: "none", width: 0 },
  });
  applyPresentationChartFont(result, { fontFamily: font });
  if (!options.asset) {
    chartOwners.add(slideRecords.length);
    slideRecords.at(-1).charts.push(identifier);
  }
  return result;
}

function paragraphRows(slide, rows, options = {}) {
  const top = options.top ?? 210;
  const gap = options.gap ?? 92;
  rows.forEach((row, index) => {
    text(slide, row[0], 66, top + index * gap, options.labelWidth ?? 270, 48, 27, { bold: true });
    text(slide, row[1], options.bodyX ?? 365, top + index * gap, options.bodyWidth ?? 850, 65, options.size ?? 26);
    if (index < rows.length - 1) line(slide, 66, top + index * gap + gap - 10, 1214, top + index * gap + gap - 10);
  });
}

function brandRule(slide) {
  for (const [left, width, fill] of [[0, 1010, "#000000"], [1010, 270, "#FFDD00"]]) {
    slide.shapes.add({ geometry: "rect", position: { left, top: 0, width, height: 9 },
      fill, line: { fill: "none", width: 0 } });
  }
}

function placementDiagram() {
  const slide = newSlide("Placement changes which reports share a Spark task", {
    subtitle: "Actual high-profile assignments, K=12. Each segment is one unchanged report",
  });
  const policies = [["equal_count", "A: equal document counts", color.blue],
                    ["token_balanced", "B: balanced source-token totals", color.orange]];
  const groups = policies.map(([policy]) => {
    const partitions = Array.from({ length: 12 }, () => []);
    for (const document of layouts[`high/${policy}/K12`].assignments) {
      partitions[document.partition_id].push(document);
    }
    return partitions;
  });
  const maximum = Math.max(...groups.flat().map(documents => documents.reduce((sum, doc) => sum + doc.source_token_count, 0)));
  policies.forEach(([policy, label, fill], panel) => {
    const x = 66 + panel * 590;
    text(slide, label, x, 188, 550, 44, 28, { bold: true });
    groups[panel].forEach((documents, partition) => {
      const y = 246 + partition * 27;
      text(slide, String(partition + 1), x, y - 1, 33, 19, 16);
      let offset = 0;
      for (const document of documents) {
        const width = 389 * document.source_token_count / maximum;
        slide.shapes.add({ geometry: "rect", name: `${policy}/p${partition}/${document.document_id}`,
          position: { left: x + 37 + offset, top: y, width, height: 18 }, fill,
          line: { fill: "#FFFFFF", width: 1.2 } });
        offset += width;
      }
      text(slide, `${(documents.reduce((sum, doc) => sum + doc.source_token_count, 0) / 1000).toFixed(1)}k`, x + 438, y - 1, 99, 20, 16);
    });
  });
  caption(slide, "Common token scale in both panels. Spark dispatches these partition tasks to available GPU workers. A partition is not a GPU.");
  diagram(slide, "D02", "Exact frozen A/B document membership and source-token totals, high profile K=12");
  notes(slide, "E02/E03. Frozen principal assignments referenced in docs/report/data/layouts.json include original archive and member paths. A uses seeded round-robin document placement. B assigns longest reports first to the smallest token total. Strong scaling fixes these memberships as GPU count changes.");
}

function batchingDiagram() {
  const slide = newSlide("Tensor batching combines independent chunk requests", {
    subtitle: "Both widths admit the same two-report window and preserve FIFO chunk order",
  });
  const labels = ["Report 1\nchunk 1", "Report 1\nchunk 2", "Report 2\nchunk 1", "Report 2\nchunk 2"];
  text(slide, "Width 1", 66, 227, 170, 40, 31, { bold: true });
  text(slide, "Four separate tensor calls", 266, 190, 870, 38, 27);
  labels.forEach((label, index) => {
    const request = processBox(slide, label, 266 + index * 237, 244, 205, 77, { size: 22, fill: "#E6F2F9" });
    const output = processBox(slide, "One summary", 266 + index * 237, 357, 205, 52, { size: 21 });
    connect(slide, request, output, { from: "bottom", to: "top" });
  });
  text(slide, "Width 4", 66, 472, 170, 40, 31, { bold: true });
  processBox(slide, "", 266, 445, 916, 145, { fill: "#FFF3DF" });
  text(slide, "One tensor call", 277, 455, 894, 43, 27, { align: "center" });
  labels.forEach((label, index) => processBox(slide, label, 277 + index * 227, 518, 218, 60, { size: 21 }));
  caption(slide, "Requests keep separate outputs. Merges remain width one. All chunks and merges in the window finish before the next window enters.");
  diagram(slide, "D03", "Width one versus width four tensor calls under the same bounded FIFO admission rule");
  notes(slide, "E06/E07. This request schematic illustrates implementation semantics, not measured call durations or one particular source graph. Cross-document chunk batches are allowed within a two-report window. Left padding and attention masks preserve request boundaries. Greedy decoding can change text with tensor shape.");
}

function executionDiagram() {
  const slide = newSlide("Independent chunks change the stage boundaries");
  text(slide, "Document-owned", 66, 183, 1148, 42, 30, { bold: true });
  for (const [index, label] of ["Report 1", "Report 2", "Report 3"].entries()) {
    processBox(slide, label + "\nChunks, then ordered merge", 66 + index * 390, 244, 366, 100, { size: 25, fill: "#E6F2F9" });
  }
  text(slide, "A worker completes each report's graph inside its partition task", 66, 358, 1148, 44, 26);
  text(slide, "Independent chunks", 66, 428, 1148, 42, 30, { bold: true });
  const chunks = processBox(slide, "All source chunks\nDistributed across tasks", 66, 494, 334, 95, { size: 25, fill: "#E6F2F9" });
  const regroup = processBox(slide, "Global barrier\nRegroup by report ID", 473, 494, 334, 95, { size: 25, fill: "#FFF3DF" });
  const merges = processBox(slide, "Ordered merges\nOne final summary per report", 880, 494, 334, 95, { size: 24 });
  connect(slide, chunks, regroup); connect(slide, regroup, merges);
  caption(slide, "Both paths use the same source chunks and merge graph. The comparison changes distribution and synchronization together.");
  diagram(slide, "D07", "Document-owned execution versus the independent chunk stage and regrouped merge stage");
  notes(slide, "E11. Separate six-run campaign, high workload, B placement, scalar FP16, three GPUs and K=12. Frozen execution/chunks.py and documents.py establish the stage structure. This comparison does not isolate only placement or network cost.");
}

function workloadDiagram() {
  const slide = newSlide("Workload size and weak scaling answer different questions");
  text(slide, "Workload size", 66, 192, 1148, 42, 31, { bold: true });
  [16, 32, 48].forEach((count, index) => processBox(slide,
    `${count} reports\n3 GPUs, K=12\n${(count * 10172).toLocaleString("en-US")} source tokens`,
    66 + index * 390, 257, 366, 118, { size: 25, fill: "#E6F2F9" }));
  text(slide, "Reduced weak scaling", 66, 416, 1148, 42, 31, { bold: true });
  [1, 2, 3].forEach((workers, index) => processBox(slide,
    `${16 * workers} reports\n${workers} GPU${workers === 1 ? "" : "s"}, K=${4 * workers}\n162,752 source tokens / GPU`,
    66 + index * 390, 481, 366, 118, { size: 24, fill: "#FFF3DF" }));
  caption(slide, "Each cell compares A with B. The N48, three-GPU conditions are shared. This size family uses different report content from the principal high profile.");
  diagram(slide, "D08", "The fixed-resource workload-size comparison and proportional-input weak-scaling comparison");
  notes(slide, "E12/E13. Frozen 16/32/48-report manifests, mean length 10,172 source tokens. K=12 for fixed three-GPU size comparisons and K=4p for weak scaling. Total source tokens are 162752,325504,488256. Three repetitions per condition. All output comparisons preserve text.");
}

function scalingDiagram() {
  const slide = newSlide("Strong and weak scaling use different baselines");
  for (const [row, title] of ["Strong scaling", "Reduced weak scaling"].entries()) {
    text(slide, title, 66, 190 + row * 206, 1148, 42, 31, { bold: true });
    [1, 2, 3].forEach((workers, index) => processBox(slide,
      row === 0 ? `${workers} GPU${workers === 1 ? "" : "s"}\n48 reports, fixed K=12`
                : `${workers} GPU${workers === 1 ? "" : "s"}\n${16 * workers} reports, K=${4 * workers}`,
      66 + index * 390, 252 + row * 206, 366, 97,
      { size: 26, fill: row === 0 ? "#E6F2F9" : "#FFF3DF" }));
    text(slide, row === 0 ? "Speedup = one-GPU time / p-GPU time" : "Weak time efficiency = T(16 reports, 1 GPU) / T(16p reports, p GPUs)",
      66, 354 + row * 206, 1148, 43, 25);
  }
  caption(slide, "Each ratio keeps the same policy and repetition. Strong scaling fixes the workload. Weak scaling fixes source tokens per allocated GPU.");
  diagram(slide, "D09", "Strong versus reduced weak scaling and their distinct denominators");
  notes(slide, "E03/E13. The two studies use separate source families. Source-token scaling does not guarantee fixed generated work or identical report semantics.");
}

function makeMainSlides() {
  let slide = presentation.slides.add();
  slide.background.fill = color.white;
  brandRule(slide);
  slideRecords.push({ number: 1, title: "Document Placement and GPU Batching for Distributed Long-Document Summarization", section: "main", charts: [], diagrams: [] });
  text(slide, "Document Placement and GPU Batching\nfor Distributed Long-Document\nSummarization", 66, 105, 1148, 255, 62, { bold: true, heading: true, name: "slide-title" });
  text(slide, "Igor Tiapkin, Zifan Si, Muhammad Masood ur Rehman\nSeamus Munkholm, Guneet Matharu, Syed Khaja Ikramuddin", 66, 407, 1148, 90, 24);
  slide.images.add({ blob: logoBytes, contentType: "image/png", alt: "University of Waterloo", fit: "contain", position: { left: 54, top: 539, width: 360, height: 143 } });
  notes(slide, "The empirical contribution evaluates existing document placement, Spark granularity and fixed GPU batching. Attribution follows the paper. No new scheduler or summarization model is claimed.");

  slide = newSlide("Equal document counts leave unequal source volume", { subtitle: "Actual high-profile input layout: four reports in every equal-count partition" });
  chart(slide, "C01", { legend: false, yTitle: "Source tokens (thousands)", xTitle: "Spark partition ID + 1", max: 80, majorUnit: 20 });
  caption(slide, "Frozen source-derived input, K=12 and 48 unchanged reports. Source volume motivates the experiment but does not determine inference time.");
  notes(slide, "This is the actual frozen equal-count layout, not invented document lengths or runtime observations. Source tokens omit generated work and merge dependencies.", ["C01"]);

  slide = newSlide("Source-aware placement under native Spark");
  text(slide, "Contribution", 66, 183, 300, 44, 30, { bold: true });
  text(slide, "A controlled empirical study of complete-document performance\nwith a fixed source-preserving summarization graph", 66, 238, 1140, 88, 31);
  paragraphRows(slide, [
    ["Placement", "When does source-token balancing improve on equal document counts?"],
    ["Execution", "How do partition count, GPU count and batching change that comparison?"],
    ["Useful work", "Do the faster configurations preserve the same final summaries?"],
  ], { top: 356, gap: 76, labelWidth: 250, bodyX: 330, bodyWidth: 880, size: 25 });
  caption(slide, "A separate supporting comparison tests independent chunks with regrouping and a global barrier.");
  notes(slide, "Research questions match the measured comparisons. E01–E11 in docs/report/evidence-map.md define the retained evidence set. Existing mechanisms and native Spark remain the baseline.");

  slide = newSlide("Complete-document summarization pipeline");
  const stages = [
    processBox(slide, "Verify source\nand tokenize", 66, 221, 236, 105),
    processBox(slide, "Create chunks\nand fixed graphs", 370, 221, 236, 105),
    processBox(slide, "Assign reports\nto K partitions", 674, 221, 236, 105),
    processBox(slide, "Native Spark\ndispatch", 978, 221, 236, 105),
  ];
  for (let i = 0; i < stages.length - 1; i++) connect(slide, stages[i], stages[i + 1]);
  const worker = processBox(slide, "One persistent FP16 Qwen replica per allocated GPU\nChunk inference and ordered scalar merges stay with the report", 242, 408, 796, 118, { fill: "#EAF2F8", size: 28 });
  connect(slide, stages[3], worker, { from: "bottom", to: "right" });
  caption(slide, "Every accepted input report produces one final summary. Logical coverage checks account for every required source chunk and merge call.");
  diagram(slide, "D01", "Implemented document-owned pipeline and complete useful work");
  notes(slide, "Frozen principal source: execution/pipeline.py, execution/documents.py, summarization/batching.py, summarization/merge.py. E01 and F1. Coverage is computational, not a guarantee that generated summaries retain every fact.");

  placementDiagram();
  batchingDiagram();

  slide = newSlide("Matched workloads control volume and source composition");
  const workloadValues = [["Profile", "Reports", "Source tokens", "Length CV", "GAO / CRS"]];
  for (const profile of ["low", "moderate", "high", "natural"]) {
    const stats = reportData.workload_statistics[profile];
    workloadValues.push([profile[0].toUpperCase() + profile.slice(1), String(stats.document_count), stats.total_source_tokens.toLocaleString("en-US"), stats.length_cv.toFixed(3), `${stats.source_counts.GAO} / ${stats.source_counts.CRS}`]);
  }
  table(slide, workloadValues, [220, 180, 265, 210, 273], { y: 205, height: 300 });
  text(slide, "Different profiles contain different reports and generated work", 66, 540, 1148, 54, 30, { bold: true });
  caption(slide, "Unchanged GovReport training reports, seed 42. Content-hash exclusion separates calibration. The natural sample uses a different token total and may overlap profiles.");
  notes(slide, "Table 1 and workload-source members in docs/report/evidence-map.md. Source counts, token totals and CV come from frozen manifests. Between-profile runtime differences do not isolate CV causally. GovReport: https://aclanthology.org/2021.naacl-main.112/.");

  slide = newSlide("Evaluation measures complete jobs with three repetitions");
  paragraphRows(slide, [
    ["Hardware and model", "Up to three RTX 3070 GPUs, 8 GiB each\nOne FP16 Qwen2.5-1.5B-Instruct replica per GPU"],
    ["Controlled work", "Main study: 48 reports/run, 2,048 tokens/chunk\nAll calls: at most 256 new tokens, natural EOS"],
    ["Study scope", "84 main-study runs, six execution-policy runs\nA separate 30-run workload-size campaign"],
    ["Measured outcome", "Configuration loading through accepted outputs\nPreparation, model loading and warmup remain included"],
  ], { top: 178, gap: 100, size: 25 });
  caption(slide, "Three repetitions per condition. Randomization occurs within stages. Shared principal controls precede later treatments by 3.3–12.4 hours.");
  notes(slide, "E01/E10. Main study: principal 72 runs and natural 12; independent execution policy has its own fresh six-run controls. Complete-job timing excludes shutdown and offline quality scoring. Model technical report: https://arxiv.org/abs/2412.15115.");

  slide = newSlide("Token balancing saves 7.8–11.4% on the high profile", { subtitle: "Scalar chunks, three GPUs, K=12 and identical final summary text" });
  chart(slide, "C02", { yTitle: "Complete-job time (s)", max: 500, majorUnit: 100, labels: true, labelFormat: "0.0", y: 215, height: 366 });
  caption(slide, "Every A/B pair uses the same repetition. Separate medians are 428.2 s for A and 392.7 s for B. Median paired saving is 8.29%.");
  notes(slide, "E02, high p=3 scalar K=12. The displayed range describes three observations and is not a confidence interval. All three pairs perform the same calls and preserve identical final text.", ["C02"]);

  slide = newSlide("Placement effects depend on workload and worker count", { subtitle: "Positive paired saving favors B. Every point is one A/B repetition pair" });
  chart(slide, "C03", { type: "line", markersOnly: true, repetitionColors: true, yTitle: "Job time saved by B", xTitle: "Profile / GPU workers (Mod = moderate)", min: -0.04, max: 0.14, majorUnit: 0.04, format: "0%", y: 212, height: 372, labelSize: 21 });
  caption(slide, "At p=2, B is slower in all low/moderate pairs. High-profile p=2 and low-profile p=3 effects change sign. A one-GPU difference cannot establish inter-GPU balance.");
  notes(slide, "E02. All 54 scalar runs and all 27 paired effects, rather than a ratio of medians. The x-axis groups configurations, not time. Three repetitions do not establish significance or equivalence.", ["C03"]);

  slide = newSlide("B shortens the native completion tail at K=12", { subtitle: "High variability, three GPUs and scalar chunks" });
  chart(slide, "C04", { yTitle: "Final-worker-only interval (s)", max: 110, majorUnit: 25, labels: true, labelFormat: "0.0", y: 215, height: 366 });
  caption(slide, "Driver-clock interval between the second-last and last native worker finishes. Physical GPU idleness and a counterfactual scheduler benefit remain unmeasured.");
  notes(slide, "E04. A intervals span 32.695–99.345 s and B spans 2.302–21.613 s. Native task finishes derive from saved Spark events. These durations are not added to job time.", ["C04"]);

  slide = newSlide("Equal count at K=3 is competitive with B at K=12", { subtitle: "High profile, three GPUs and scalar inference" });
  chart(slide, "C05", { type: "line", markersOnly: true, repetitionColors: true, yTitle: "Complete-job time (s)", min: 375, max: 455, majorUnit: 20, y: 215, height: 366 });
  caption(slide, "A at K=3 has median 392.8 s versus 392.7 s for B at K=12. Points retain all three repetitions. The two K settings come from different study stages.");
  notes(slide, "E05. Restricted point-chart axis reveals observed differences without using bar lengths. K=3 B is slower in two pairs and slightly faster in one. This does not identify a globally optimal K.", ["C05"]);

  slide = newSlide("Scalar strong scaling increases throughput sublinearly", { subtitle: "Same policy, same repetition and fixed partition membership for every baseline" });
  ["C06", "C07", "C08"].forEach((id, index) => {
    text(slide, data.charts[id].title, 70 + index * 390, 205, 350, 35, 27, { bold: true, align: "center" });
    chart(slide, id, { type: "line", x: 64 + index * 390, y: 245, width: 365, height: 330, legend: false, xTitle: "GPU workers", yTitle: index === 0 ? "Speedup T(1) / T(p)" : undefined, min: 0.9, max: 3.2, majorUnit: 1, format: "0.0", labelSize: 21 });
  });
  [
    ["A R1", "#56B4E9"], ["A R2", "#009E73"], ["A R3", "#CC79A7"],
    ["B R1", "#E69F00"], ["B R2", "#882255"], ["B R3", "#332288"],
    ["A median", color.blue], ["B median", color.orange],
  ].forEach(([label, fill], index) => {
    const x = 66 + index * 144;
    slide.shapes.add({ geometry: "rect", position: { left: x, top: 587, width: 14, height: 14 },
      fill, line: { fill: "none", width: 0 } });
    text(slide, label, x + 21, 581, 120, 25, 17);
  });
  caption(slide, "Blue/orange lines show A/B medians. The legend identifies each policy and repetition. Gray marks linear scaling. Three-GPU speedups span 2.42–2.86.");
  notes(slide, "E03. Ratios use each policy's own one-GPU baseline. The linear series is a mathematical reference, not data. Added workers also add host resources. No batched one-GPU baselines exist in this matrix.", ["C06", "C07", "C08"]);

  slide = newSlide("Width four reduces measured complete-job time", { subtitle: "Paired width-one / width-four ratios at three GPUs and K=12" });
  chart(slide, "N01", { type: "line", markersOnly: true, repetitionColors: true, yTitle: "Complete-job speedup", min: 1, max: 1.8, majorUnit: 0.2, format: "0.0", y: 215, height: 366 });
  caption(slide, "Every point uses the same workload, policy and repetition. Ratios span 1.43–1.71. Principal scalar controls precede treatment; changed text leaves quality preservation inconclusive.");
  notes(slide, "E06/E08. N01 directly shows paired ratios, not ratios of separate condition medians. All 36 runs are retained. Raw complete-job times remain in the paper appendix and supporting batching slides.", ["N01"]);

  slide = newSlide("Batching changes the absolute placement benefit", { subtitle: "Difference of matched A-minus-B time differences, in seconds" });
  chart(slide, "N02", { type: "line", markersOnly: true, repetitionColors: true, yTitle: "Change in A-minus-B time (s)", min: -60, max: 60, majorUnit: 20, format: "0", y: 215, height: 366 });
  caption(slide, "Negative values mean B's absolute benefit shrinks. This occurs in every high-profile repetition. The natural interaction changes sign; percentage contrasts use changing denominators.");
  notes(slide, "E06. Formula is (T_A4−T_B4)−(T_A1−T_B1). This is an interaction in seconds, not a difference of percentages. Stage separation and changed summaries qualify interpretation.", ["N02"]);

  slide = newSlide("Actual batches include partially filled tensors", { subtitle: "Requested chunk width four; all six workload/policy conditions" });
  chart(slide, "N03", { x: 66, y: 230, width: 760, height: 344, stacked: true, colors: palette.batch_widths, yTitle: "Fraction of physical chunk batches", min: 0, max: 1, majorUnit: 0.25, format: "0%", labelSize: 20, legendSize: 20 });
  text(slide, "3.32–3.64", 880, 235, 330, 52, 40, { bold: true });
  text(slide, "Mean requests per chunk batch", 880, 291, 330, 63, 25);
  text(slide, "26.4–30.0%", 880, 371, 330, 52, 38, { bold: true });
  text(slide, "Scalar merges' share of summed generation time", 880, 429, 330, 94, 25);
  caption(slide, "Histograms repeat within each condition. The largest sampled memory peak is 4.34 GiB. Summed generation is parallel work; memory samples do not validate a larger width.");
  notes(slide, "E07. Fractions count physical chunk batches, not requests. Exact counts and all 18 source runs are in N03. Underfill does not establish a faster alternative admission policy.", ["N03"]);

  slide = newSlide("Faster batched runs change final summary text", { subtitle: "Width four versus width one, with 48 reports in each workload" });
  chart(slide, "C15", { legend: false, yTitle: "Changed final summaries / 48", min: 0, max: 48, majorUnit: 12, labels: true, labelFormat: "0", y: 215, height: 366 });
  caption(slide, "All 102 required main-study comparisons pass structural checks. Changed-text cases remain inconclusive under the declared rule. No semantic noninferiority margin was specified.");
  notes(slide, "E09. These six text-set contrasts recur identically across repetitions and are not eighteen independent quality samples. Across all 102 required pairs, 75 preserve identical text and 27 are inconclusive. ROUGE does not establish factuality or coherence.", ["C15"]);

  executionDiagram();

  slide = newSlide("Independent chunks show no consistent job-time advantage", { subtitle: "Separate six-run comparison, high profile, three GPUs, K=12 and scalar FP16" });
  chart(slide, "C16", { x: 66, y: 226, width: 700, height: 356, legend: false, yTitle: "Complete-job time saved", min: -0.01, max: 0.03, majorUnit: 0.01, format: "0%", labels: true, labelFormat: "0.00%" });
  text(slide, "Same source chunks\nSame ordered merge graph\nIdentical final summaries", 824, 239, 390, 145, 28, { bold: true });
  text(slide, "The independent path adds a global chunk barrier and a regroup shuffle before merging", 824, 419, 390, 138, 28);
  caption(slide, "Median paired saving is 0.05%. Two pairs differ by less than 0.22 s and one saves 8.69 s. Fresh document-owned controls belong to this campaign.");
  notes(slide, "E11. Campaign 2cae44c5ac95a36f61c0. The execution policy changes distribution, barrier placement and merge stage structure together. It does not isolate only chunk placement and provides no batched or equal-count comparison.", ["C16"]);

  workloadDiagram();

  slide = newSlide("Placement gains do not grow steadily with workload size", { subtitle: "Separate size family, three GPUs, K=12 and scalar FP16 inference" });
  chart(slide, "S01", { type: "line", markersOnly: true, repetitionColors: true, yTitle: "Complete-job time saved by B", xTitle: "Reports", min: -0.05, max: 0.16, majorUnit: 0.05, format: "0%", y: 215, height: 366 });
  caption(slide, "B is faster in 2/3, 1/3 and 3/3 pairs at 16, 32 and 48 reports. Assignment stays below 0.86 ms. No monotonic break-even point emerges.");
  notes(slide, "E12. Campaign 146fc453b9c1518ee06b. Workloads have mean source length 10172 tokens, CV 0.866/0.870/0.867 and GAO/CRS ratio 5:3. Content differs across sizes and from the original principal high profile. All nine size pairs retain identical text. At N32, equal-count repetition 2 takes 336.27 s with an 83.02 s final-worker-only tail, versus 291.19/286.61 s and 23.85/19.17 s in repetitions 1/3. All valid observations remain included. Complete-job savings already include preparation and placement costs.", ["S01"]);

  slide = newSlide("Runtime changes little as source volume grows with GPUs", { subtitle: "Reduced weak scaling: 16 reports and 162,752 source tokens per GPU, K=4p" });
  ["A", "B"].forEach((policy, index) => {
    const id = "S02" + policy;
    data.charts[id] = { ...data.charts.S02, title: "Weak scaling: policy " + policy,
      source_runs: data.charts.S02.source_runs.filter(run => run.run_id.includes("-" + policy.toLowerCase() + "-")),
      series: data.charts.S02.series.filter(series => series.name.startsWith(policy + " ") || series.kind === "reference") };
    text(slide, "Policy " + policy, 70 + index * 590, 184, 540, 38, 28, { bold: true, align: "center" });
    chart(slide, id, { type: "line", repetitionColors: true, x: 66 + index * 590, width: 558,
      yTitle: index === 0 ? "Weak time efficiency" : undefined, xTitle: "GPUs / reports",
      min: 0.94, max: 1.02, majorUnit: 0.02, format: "0%", legend: true, legendSize: 18,
      y: 231, height: 345, labelSize: 21 });
  });
  caption(slide, "Three-GPU efficiency ranges from 95.6% to 98.5%. Each ratio uses the same policy's one-GPU baseline in that repetition. The dotted line marks ideal efficiency.");
  notes(slide, "E13. E=T(16 reports,1 GPU)/T(16*p reports,p GPUs), including startup and preparation. One to three GPUs, equal source tokens per GPU and K=4p. Content and merge demand differ. All 15 campaign output comparisons pass with identical text.", ["S02A", "S02B"]);

  slide = newSlide("The evidence supports conditional conclusions");
  paragraphRows(slide, [
    ["Repetition", "All 40 conditions retain three runs. Observed ranges do not establish significance"],
    ["Time controls", "Shared baselines precede later treatments by 3.3–12.4 hours"],
    ["Workload scope", "One model, 16–48-report workloads and up to three matching GPUs"],
    ["Summary quality", "Coverage and ROUGE leave factuality and semantic equivalence unassessed"],
  ], { top: 187, gap: 96 });
  caption(slide, "Pre-run records have incomplete main-study coverage. The evidence does not continuously establish absence of unrelated CPU or GPU activity.");
  notes(slide, "E01/E09/E10 and paper discussion. Preserve all observations. The analysis retains all accepted timings. Between-profile content and generated work differ.");

  slide = newSlide("Complete-job performance depends on execution choices");
  paragraphRows(slide, [
    ["Placement", "B helps high variability at p=3 and K=12 under scalar inference"],
    ["Native baseline", "Equal count at K=3 remains competitive with B at K=12"],
    ["Batching", "Measured job speedups reach 1.43–1.71, with output preservation inconclusive"],
    ["Execution policy", "Independent chunks preserve text without a consistent complete-job gain"],
    ["Workload growth", "Three-GPU weak efficiency is 95.6–98.5%, with mixed size-dependent placement effects"],
  ], { top: 175, gap: 83, size: 25 });
  caption(slide, "The contribution is a reproducible empirical comparison of established mechanisms under explicit useful-work and evidence controls.");
  notes(slide, "Conclusion uses E02/E05/E06/E09/E11/E12/E13, retaining all material qualifications. Weak scaling is limited to one to three GPUs. The appendix provides controls and full comparisons.");
}

function makeAppendix() {
  appendixStarted = true;
  let slide = newSlide("Pinned model, dataset and runtime controls");
  table(slide, [
    ["Control", "Retained setting"],
    ["GPUs / replicas", "RTX 3070, 8 GiB each, one complete FP16 replica per GPU"],
    ["Software", "Python 3.12.14, Spark 4.0.1, Java 21, Torch 2.6.0 / CUDA 12.4"],
    ["Generation", "Transformers 4.51.3, SDPA, greedy decoding, natural EOS"],
    ["Input / output", "2,048 source tokens per chunk, at most 256 new tokens per call"],
    ["Merging / supply", "32,000-token merge payload cap, two-report windows, FIFO, zero wait"],
  ], [275, 873], { y: 185, height: 367, size: 24 });
  caption(slide, "Dataset: launch/gov_report, plain_text train. Model: Qwen/Qwen2.5-1.5B-Instruct. Exact revisions and source/configuration hashes remain in the frozen plans and notes.");
  notes(slide, "Dataset revision 32feeaede49fed993aef070bc4da09263fd0429a. Model/tokenizer revision 989aa7980e4cf806f80c7fef2b1adb7bc71aa306. One CPU core per executor/task and one PyTorch thread per model. Model context 32768. Completed-summary reuse is disabled. Source: retained resolved-config.json files.");

  slide = newSlide("Experimental comparisons");
  table(slide, [
    ["Study block", "Conditions", "Repetitions", "Runs"],
    ["Scalar length / strong scaling", "18", "3", "54"],
    ["High-profile partition control", "2", "3", "6"],
    ["Low/high batching additions", "4", "3", "12"],
    ["Natural sample", "4", "3", "12"],
    ["Main-study total", "28", "3", "84"],
    ["Separate execution-policy study", "2", "3", "6"],
    ["Separate size / weak scaling", "10", "3", "30"],
  ], [555, 205, 200, 188], { y: 178, height: 404, size: 23, verticalMargin: 5 });
  caption(slide, "120 accepted runs in separate cohorts. The 30-run size study shares its six N48,p3 runs between size and weak-scaling comparisons.");
  notes(slide, "E01/E11/E12/E13. Campaign IDs: principal fc9c2feb908d5e168fa8, natural d92d0913946d2312cb8e, execution policy 2cae44c5ac95a36f61c0, size146fc453b9c1518ee06b. 54+6+12+12=84, plus separate six and 30 runs. The size campaign retains a quota-interrupted first attempt and its explicit accepted retry. Count accepted runs, not all attempts.");

  slide = newSlide("Complete-job timing includes startup and preparation");
  const names = ["Configuration\nloading", "Verify / tokenize\nand place", "Spark / model\nload and warmup", "Execute chunks\nand merges", "Write outputs\nand validate"];
  const boxes = names.map((name, i) => processBox(slide, name, 66 + i * 234, 272, 210, 123, { size: 24 }));
  for (let i = 0; i < boxes.length - 1; i++) connect(slide, boxes[i], boxes[i + 1]);
  text(slide, "Clock starts", 66, 220, 220, 35, 27, { bold: true });
  text(slide, "Clock stops", 1002, 415, 210, 35, 27, { bold: true });
  text(slide, "Spark shutdown and offline quality scoring occur after the complete-job clock", 66, 503, 1148, 78, 30);
  caption(slide, "Nested phase timers and summed parallel generation are different measurements. They do not form an additional additive wall-time breakdown.");
  diagram(slide, "D04", "Authoritative complete-job clock and excluded shutdown/offline scoring");
  notes(slide, "Raw timing.json files include_configuration_loading=true for all 120 retained accepted runs. E10 and report metrics section. The clock stops after writing outputs, validating traces and writing the acceptance record.");

  slide = newSlide("Preparation and initialization remain visible in job time");
  const ranges = [
    ["Measured span", "Observed range", "Interpretation"],
    ["Outside execution", "36.2–39.2 s", "Complete job minus measured execution phase"],
    ["Initialization / warmup", "23.6–25.8 s", "Replica initialization and configured scalar warmup"],
    ["Corpus preparation", "11.4–12.3 s", "Verification, tokenization and graph preparation"],
    ["Partition assignment", "0.52–1.56 ms", "Measured placement at this workload size"],
  ];
  table(slide, ranges, [335, 225, 588], { y: 204, height: 319, size: 24 });
  caption(slide, "All 84 main-study observations. Preparation common to A/B stays charged to both. Small assignment cost does not establish a workload-size break-even threshold.");
  notes(slide, "E10. Values are extrema across all principal/natural observations, retaining units and raw timing boundaries. The first row includes other outside-execution work, so the following rows are not extra costs to add to it.");

  slide = newSlide("Full scalar runtime and paired-effect values");
  table(slide, [["Profile", "GPUs", "A median (s)", "B median (s)", "Paired B saving range (%)"], ...data.tables.scalar_runtime], [190, 110, 225, 225, 398], { y: 164, height: 438, size: 23, verticalMargin: 3 });
  caption(slide, "K=12 and chunk width one. Time medians use three runs. Saving ranges use the three within-repetition A/B percentages, rather than a ratio of medians.");
  notes(slide, "E02. Every underlying run and exact paired calculation appears in C03 and chart_data.json. Source: evidence/full-study/study.json. Table is a compact numerical complement to the full paired-effects slide.");

  slide = newSlide("Three-GPU throughput per allocated GPU-hour", { subtitle: "Scalar chunks, K=12. Useful work is accepted reports; each point retains a repetition" });
  chart(slide, "C21", { type: "line", markersOnly: true, repetitionColors: true, yTitle: "Reports per allocated GPU-hour", min: 120, max: 160, majorUnit: 10, format: "0", y: 215, height: 366 });
  caption(slide, "G = 3600 × 48 / (3 × complete-job seconds). Higher aggregate throughput coexists with sublinear speedup and scaling efficiency below one.");
  notes(slide, "E03. Restricted point-chart axis avoids treating modest differences as bar lengths. The same 18 scalar three-GPU runs supply these ratios. Allocated GPU time includes initialization and preparation.", ["C21"]);

  slide = newSlide("The natural sample gives a bounded external check", { subtitle: "48 reports, 558,451 source tokens, CV 0.980 and no length/source quotas" });
  chart(slide, "C17", { type: "line", repetitionColors: true, yTitle: "Paired job time saved by B", min: -0.08, max: 0.20, majorUnit: 0.04, format: "0%", y: 215, height: 366 });
  caption(slide, "Scalar effects change sign. Width four favors B in all three pairs, with changed text. The sample differs in volume/composition and can overlap the targeted profiles.");
  notes(slide, "E08. This is one selected uniformly sampled natural workload, not independent replication of every profile. Its batching interaction also changes sign across repetitions.", ["C17"]);

  slide = newSlide("Padding and EOS consume different tensor slots");
  ["C18", "C19"].forEach((id, i) => {
    text(slide, data.charts[id].title, 70 + i * 590, 177, 540, 45, 28, { bold: true, align: "center" });
    chart(slide, id, { x: 66 + i * 590, y: 235, width: 558, height: 350, legend: false, yTitle: i === 0 ? "Padding / padded input slots" : "Inactive / total generated slots", min: 0, max: 0.20, majorUnit: 0.05, format: "0%", labelSize: 20 });
  });
  caption(slide, "Width-four accounting repeats identically within each condition. Input padding spans 6.2–8.8% and EOS inactivity 15.1–18.2%. Different denominators prevent adding these percentages.");
  notes(slide, "E07. Padding fraction is pad/(input+pad). EOS inactivity is inactive/(active generated+inactive). The evidence measures filler slots, not kernel utilization, compute saturation or a causal throughput loss.", ["C18", "C19"]);

  slide = newSlide("Reference-overlap changes have mixed signs", { subtitle: "Document-macro F1 at width four minus width one, on a 0–1 scale" });
  chart(slide, "C20", { type: "line", markersOnly: true, repetitionColors: true, yTitle: "Change in macro F1", min: -0.006, max: 0.004, majorUnit: 0.002, format: "+0.000;-0.000;0.000", y: 215, height: 366 });
  caption(slide, "Each category is one text-set contrast. Repetitions preserve identical text within a condition. Small mean changes do not establish equivalence or factual accuracy.");
  notes(slide, "E09. Rouge-score 0.1.2 with Porter stemming. ROUGE-L is rougeL, not rougeLsum. Identical repeated outputs are collapsed. No semantic or ROUGE noninferiority margin was declared.", ["C20"]);

  slide = newSlide("Scalar outputs preserve text across the declared contrasts");
  table(slide, [["Profile", "ROUGE-1", "ROUGE-2", "ROUGE-L"], ...data.tables.scalar_quality], [305, 281, 281, 281], { y: 205, height: 287, size: 26 });
  text(slide, "75 of 102 required pairs preserve identical text\n27 changed-text pairs remain inconclusive and involve batching", 66, 526, 1148, 80, 29, { bold: true });
  caption(slide, "Macro F1 uses the original references. Across all 4,032 document executions, 254 source/reference/summary triples are unique. Timing repetitions do not create new quality samples.");
  notes(slide, "E09. Each profile's scalar outputs are identical across worker count, policy and repetitions, including partition controls where declared. Cross-profile absolute metrics involve different texts and are not a model-quality comparison. Completeness is a separate structural check.");

  slide = newSlide("The evaluated merge graphs are shallow", { subtitle: "The implementation supports recursive graphs, but these workloads exercise zero or one merge per report" });
  text(slide, "GAO_GAO-11-299", 66, 217, 500, 42, 27, { bold: true });
  const sourceOne = processBox(slide, "One source chunk", 66, 280, 270, 77);
  const summaryOne = processBox(slide, "Chunk summary", 454, 280, 270, 77);
  const finalOne = processBox(slide, "Final summary", 842, 280, 270, 77);
  connect(slide, sourceOne, summaryOne); connect(slide, summaryOne, finalOne);
  text(slide, "GAO_GAO-04-9", 66, 393, 500, 42, 27, { bold: true });
  const leaves = processBox(slide, "Nine ordered chunks\nchunk:0 through chunk:8", 66, 457, 330, 90, { size: 25 });
  const summaries = processBox(slide, "Nine chunk summaries", 478, 457, 330, 90, { size: 25 });
  const finalMerge = processBox(slide, "One ordered merge\nFinal summary", 890, 457, 324, 90, { size: 25 });
  connect(slide, leaves, summaries); connect(slide, summaries, finalMerge);
  caption(slide, "Actual high-profile document IDs and graphs. The conservative fan-in is 124. Three high-profile reports have one chunk and require no merge call.");
  diagram(slide, "D05", "Actual one-chunk and nine-chunk evaluated document graphs");
  notes(slide, "Original high manifest 9a3b33bea9599123d066da43828e73cbbe0965ed6daa7ffcde19d754bc1bffb4 and per-run plans.json. The original 90 runs each contain 48 graphs with fan-in 124 and at most one merge node per report. The separate size family adds 16/32/48-report graphs. Graph coverage does not establish semantic fact retention.");

  slide = newSlide("Independent chunks add a global stage boundary");
  chart(slide, "C22", { x: 66, y: 210, width: 670, height: 367, yTitle: "Native stage span (s)", min: 0, max: 330, majorUnit: 100, labelSize: 21 });
  table(slide, [["Rep.", "Document (s)", "Chunks (s)", "Saved (s)"], ...data.tables.execution_pairs], [72, 132, 132, 122], { x: 757, y: 246, width: 458, height: 233, size: 21 });
  caption(slide, "A 0.488–0.493 s chunk-to-merge gap includes collection, dispatch and synchronization. Regroup writes 351,864 bytes per run. Neither quantity isolates transfer latency.");
  notes(slide, "E11. Independent chunk-stage spans 284.95–286.06 s, merge-stage spans 61.22–63.34 s. Different stages contain different work; final-worker-only intervals must not be added or treated as physical GPU idle time. The three timing pairs use the same separate campaign.", ["C22"]);

  slide = newSlide("All scalar repetitions remain in the analysis", { subtitle: "Deviation from each condition's own median, K=12 and chunk width one" });
  ["Vlow", "Vmoderate", "Vhigh"].forEach((id, index) => {
    text(slide, data.charts[id].title, 70 + index * 390, 205, 350, 35, 27, { bold: true, align: "center" });
    chart(slide, id, { type: "line", markersOnly: true, repetitionColors: true, x: 64 + index * 390, y: 245, width: 365, height: 342, legend: false, yTitle: index === 0 ? "Deviation from median (%)" : undefined, min: -6, max: 12, majorUnit: 6, labelSize: 19 });
  });
  caption(slide, "A/1 means policy A with one GPU. All 54 scalar runs are shown. Circles R1, squares R2, triangles R3. Deviations describe variation without identifying contamination.");
  notes(slide, "E10. No slow valid run is removed. N04 covers all 18 principal scalar conditions, repetitions 1–3. The companion variation slide shows the remaining principal/natural conditions.", ["N04"]);

  scalingDiagram();

  slide = newSlide("Relationship to established systems research");
  paragraphRows(slide, [
    ["Spark and skew", "Explicit partition layouts under native dispatch, without a new scheduler"],
    ["Long documents", "A fixed chunk/merge graph using a pinned pretrained model"],
    ["LLM inference", "Fixed tensor batching, with complete replicas and offline document jobs"],
    ["Evaluation", "Complete-job comparisons with preserved repetitions and output checks"],
  ], { top: 188, gap: 95, size: 27 });
  caption(slide, "Relevant foundations include RDDs, SkewTune, SummN, Orca and empirical Spark performance analysis. No external system's reported speedup substitutes for local measurements.");
  notes(slide, "Zaharia et al., RDDs, NSDI 2012: https://www.usenix.org/system/files/conference/nsdi12/nsdi12-final138.pdf\nKwon et al., SkewTune, SIGMOD 2012: https://nuage.cs.washington.edu/pubs/sigmod2012-kwon-correct.pdf\nZhang et al., SummN, ACL 2022: https://aclanthology.org/2022.acl-long.112/\nYu et al., Orca, OSDI 2022: https://www.usenix.org/conference/osdi22/presentation/yu\nOusterhout et al., Making Sense of Performance, NSDI 2015: https://www.usenix.org/conference/nsdi15/technical-sessions/presentation/ousterhout\nThese comparisons establish positioning, not measured competition against those systems.");

  slide = newSlide("Saved evidence supports local analysis reproduction");
  const lineage = [
    processBox(slide, "Frozen plans\nInputs and source", 66, 249, 245, 107),
    processBox(slide, "Raw traces\nTiming and outputs", 367, 249, 245, 107),
    processBox(slide, "Local validated\nanalysis", 668, 249, 245, 107),
    processBox(slide, "Paired charts\nTables and maps", 969, 249, 245, 107),
  ];
  for (let i = 0; i < lineage.length - 1; i++) connect(slide, lineage[i], lineage[i + 1]);
  text(slide, "Principal     fc9c2feb908d5e168fa8\nNatural        d92d0913946d2312cb8e\nExecution   2cae44c5ac95a36f61c0\nSize              146fc453b9c1518ee06b", 66, 425, 1148, 166, 27);
  caption(slide, "Hashes bind source evidence to the exported observations. Native PowerPoint charts retain literal measured/derived values, with run IDs and formulas in the evidence map.");
  diagram(slide, "D06", "Saved evidence to local validation, scientific analysis and presentation figures");
  notes(slide, "Sources: evidence/full-study/principal.tar.gz, natural.tar.gz, study.json; evidence/execution-policy/campaign.tar.gz and stage-diagnostics.json. Prior local review regenerated quality and diagnostics byte for byte. Reproduction uses saved artifacts, without model loading or new GPU inference. New literal embedded chart workbooks preserve values, not original experiment formulas.");

  slide = newSlide("Variation in the remaining ten conditions", { subtitle: "K=3 controls, width-four additions and the natural sample" });
  ["Vcontrols", "Vnatural"].forEach((id, index) => {
    text(slide, data.charts[id].title, 75 + index * 590, 205, 540, 35, 28, { bold: true, align: "center" });
    chart(slide, id, { type: "line", markersOnly: true, repetitionColors: true, x: 66 + index * 590, y: 245, width: 558, height: 342, yTitle: index === 0 ? "Deviation from median (%)" : undefined, min: -6, max: 12, majorUnit: 6, labelSize: 20 });
  });
  caption(slide, "The two variation slides include all 84 main-study runs. H/L identify high/low profiles; w is chunk width. Zero marks a median, without defining an acceptance threshold.");
  notes(slide, "E10. The complete principal/natural condition set replaces a selected list of the most variable cases. Source N05 and the run register retain exact condition identities.", ["N05"]);

  slide = newSlide("Measured source-length distributions", { subtitle: "Empirical cumulative distributions of 48 unchanged reports per workload" });
  chart(slide, "N06", { type: "scatter", ecdf: true, colors: [color.blue, color.orange, color.green, "#6C4B7C"], xMin: 0, xMax: 80, xMajor: 20, xFormat: "0", xTitle: "Source length (thousand tokens)", yTitle: "Cumulative fraction of reports", min: 0, max: 1, majorUnit: 0.25, format: "0%", y: 215, height: 366 });
  caption(slide, "The targeted profiles share 488,256 source tokens each; natural has 558,451. Different report content prevents a length-only causal interpretation.");
  notes(slide, "Frozen workload archive members are recorded in N06.manifests. This chart shows source controls, not runtime outcomes.", ["N06"]);

  slide = newSlide("Per-document reference-overlap changes", { subtitle: "ROUGE-L F1 at width four minus width one, 48 paired reports per panel/policy" });
  ["N07", "N08", "N09"].forEach((id, index) => {
    text(slide, data.charts[id].title, 70 + index * 390, 205, 350, 35, 27, { bold: true, align: "center" });
    chart(slide, id, { type: "scatter", ecdf: true, x: 64 + index * 390, y: 245, width: 365, height: 342, xMin: -.08, xMax: .08, xMajor: .08, xFormat: "0.00", xTitle: "Change in ROUGE-L F1", yTitle: index === 0 ? "Cumulative fraction" : undefined, min: 0, max: 1, majorUnit: .5, format: "0%", labelSize: 19, legendSize: 18 });
  });
  caption(slide, "Blue A, orange B. Each output set repeats identically across timing repetitions. Zero can include changed text with equal overlap; these curves do not establish factuality or noninferiority.");
  notes(slide, "E09. N07–N09 retain per-document deltas and original run pairs. Only representative R1 output comparisons enter each curve, after verifying condition text identity for R1–R3.", ["N07", "N08", "N09"]);

  for (const policy of ["A", "B"]) {
    slide = newSlide("Raw batching times: policy " + policy, { subtitle: "Three GPUs, K=12. Widths are categorical. Diamonds mark condition medians" });
    ["C09", "C10", "C11"].forEach((baseId, index) => {
      const id = baseId + policy;
      data.charts[id] = { ...data.charts[baseId], title: data.charts[baseId].title + " / " + policy,
        source_runs: data.charts[baseId].source_runs.filter(run => run.run_id.includes("-" + policy.toLowerCase() + "-")),
        series: data.charts[baseId].series.filter(series => series.name.startsWith(policy + " ")) };
      text(slide, data.charts[baseId].title, 70 + index * 390, 205, 350, 35, 27, { bold: true, align: "center" });
      chart(slide, id, { type: "line", categorical: true, repetitionColors: true,
        x: 64 + index * 390, y: 245, width: 365, height: 342, legend: index === 1,
        legendSize: 17, xTitle: "Maximum chunk width",
        yTitle: index === 0 ? "Complete-job time (s)" : undefined,
        min: 230, max: 530, majorUnit: 100, labelSize: 21 });
    });
    caption(slide, "R1 blue, R2 orange, R3 green. Each panel retains six jobs. The black diamonds mark medians. Scalar principal controls precede batching treatments.");
    notes(slide, "E06/E08. Complete-job time includes initialization and preparation. Width four changes text. Absolute observations complement the paired speedup analysis.", ["C09" + policy, "C10" + policy, "C11" + policy]);
  }

  slide = newSlide("Runtime variation across the experimental conditions", { subtitle: "Six largest observed ranges among 40 conditions, all at p=3 and K=12" });
  table(slide, data.tables.rerun_review, [420, 175, 175, 175, 203], { y: 214, height: 321, size: 23, verticalMargin: 5 });
  text(slide, "Range = 100 × (maximum − minimum) / median. w1/w4 is chunk width.", 66, 553, 1148, 38, 23, { color: color.muted });
  caption(slide, "Every condition retains its three accepted timings. This descriptive ranking does not identify outliers or justify excluding slow observations.");
  notes(slide, "E14. Source: evidence/all-study-review/review.json, condition-review.csv, runs.csv and rerun-decision.json. Original raw timing and metrics members are retained per observation. " + rerunReview.selection + " Native final-worker-only intervals for size N16 A are 3.096,37.189,38.252 s, while time outside execution is36.632–36.792 s. Size N32 A repetition2 has an83.024 s native tail. These co-occurring observations do not prove external interference or isolate counterfactual saved time. All accepted runs preserve their own condition's text across repetitions. Across declared comparisons,93 preserve identical text and27 changed-text cases remain inconclusive. Additional timing repeats cannot establish semantic noninferiority.");

}

async function writeBlob(filename, blob) {
  await fs.writeFile(filename, new Uint8Array(await blob.arrayBuffer()));
}

async function main() {
  makeMainSlides();
  makeAppendix();
  const owned = new Set(slideRecords.flatMap(slide => slide.charts));
  data.charts = Object.fromEntries(Object.entries(data.charts).filter(([id]) => owned.has(id)));
  await fs.mkdir(path.join(directory, "data"), { recursive: true });
  await fs.mkdir(path.join(buildDirectory, "audit"), { recursive: true });
  await fs.mkdir(path.join(buildDirectory, "output"), { recursive: true });
  await fs.writeFile(path.join(directory, "data/chart-data.json"), JSON.stringify(data, null, 2) + "\n");
  if (presentation.slides.items.length !== 46) throw new Error("Unexpected authored slide count");
  const candidatePath = path.join(buildDirectory, `candidate-${version}.pptx`);
  await fs.writeFile(path.join(directory, "data/slide-manifest.json"), JSON.stringify({ slides: slideRecords, diagrams: diagramRecords }, null, 2) + "\n");
  const renderDirectory = path.join(buildDirectory, `render-${version}`);
  await fs.mkdir(renderDirectory, { recursive: true });
  for (let index = 0; index < presentation.slides.items.length; index++) {
    const slide = presentation.slides.items[index];
    const stem = `slide-${String(index + 1).padStart(2, "0")}`;
    await writeBlob(path.join(renderDirectory, `${stem}.png`), await presentation.export({ slide, format: "png", scale: 1.25 }));
    const layout = await slide.export({ format: "layout" });
    await fs.writeFile(path.join(renderDirectory, `${stem}.layout.json`), await layout.text());
  }
  await (await PresentationFile.exportPptx(presentation)).save(candidatePath);
  const finalPath = path.join(directory, "presentation.pptx");
  const buildIdentity = Date.now();
  const validatedPath = path.join(buildDirectory, `output/validated-${version}-${buildIdentity}.pptx`);
  const validationReceipt = path.join(buildDirectory, `audit/finalization-${version}-${buildIdentity}.json`);
  await finalizePresentation({
    workspaceDir: buildDirectory, candidatePath, finalPath: validatedPath,
    pythonExecutable: process.env.RUNTIME_PYTHON,
    integrityValidatorPath: path.join(skill, "container_tools/inspect_presentation_package_integrity.py"),
    layoutValidatorPath: path.join(skill, "container_tools/inspect_presentation_layout_geometry.py"),
    layoutArgs: ["--expected-slide-size-emu", "12192000,6858000", "--validate-heading-fit",
      ...[...new Set(tableOwners)].flatMap(number => ["--require-native-table-slide", String(number)])],
    requiredNativeTableOwnerSlides: [...new Set(tableOwners)],
    requiredNativeChartOwnerSlides: [...chartOwners],
    fontPolicy: { basis: "user_request", families: [font, headingFont] },
    materializeLiteralChartWorkbooks: true,
    nativeChartTargetApplication: "portable",
    verifyArtifactToolImport: true,
    receiptPath: validationReceipt,
  });
  await fs.copyFile(validatedPath, finalPath);
  await fs.copyFile(validationReceipt, path.join(buildDirectory, "finalization.json"));
  const inputs = ["scripts/build_presentation.mjs", "docs/presentation/assets/waterloo-logo.png",
    "docs/presentation/assets/BarlowCondensed-Bold.ttf",
    ...["chart_data", "report_data", "comparison_data", "workload_scaling_data", "rerun_review_data", "style", "layouts"].map(name => `docs/report/data/${name}.json`)];
  const digest = async filename => createHash("sha256").update(await fs.readFile(path.join(root, filename))).digest("hex");
  const hashes = async names => Object.fromEntries(await Promise.all(names.map(async name => [name, await digest(name)])));
  await fs.writeFile(path.join(directory, "data/provenance.json"), JSON.stringify({
    input_files: await hashes(inputs),
    output_files: await hashes(["docs/presentation/presentation.pptx", "docs/presentation/data/chart-data.json", "docs/presentation/data/slide-manifest.json"]),
  }, null, 2) + "\n");
  console.log(JSON.stringify({ finalPath, slideCount: slideRecords.length,
    nativeCharts: Object.keys(data.charts).length, diagrams: diagramRecords.length }));
}

await main().catch(error => { console.error(error.message); console.error(error.stack?.split("\n").slice(-6).join("\n")); process.exitCode = 1; });
