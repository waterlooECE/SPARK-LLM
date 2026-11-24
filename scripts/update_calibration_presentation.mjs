import fs from "node:fs/promises";
import path from "node:path";
import { createHash } from "node:crypto";
import { execFileSync } from "node:child_process";
import { fileURLToPath, pathToFileURL } from "node:url";
import { addAFResults } from "./af_presentation.mjs";
import { addNebulaResults } from "./nebula_presentation.mjs";
import { addNebula1024Results } from "./nebula_1024_presentation.mjs";
import { addTraceAnalysis } from "./nebula_trace_presentation.mjs";
import { addNebulaRelatedWork } from "./nebula_related_work_presentation.mjs";
import { addNebula14BSnapshot, addNebulaFlopEstimates } from "./update_nebula_14b_presentation.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const source = path.join(root, "docs/presentation/presentation.pptx");
const dataPath = path.join(root, "docs/report/data/calibration_data.json");
const inputShapePath = path.join(root, "docs/report/data/input_shape_data.json");
const chunkSizePath = path.join(root, "docs/report/data/chunk_size_data.json");
const chartDataPath = path.join(root, "docs/presentation/data/chart-data.json");
const manifestPath = path.join(root, "docs/presentation/data/slide-manifest.json");
const stylePath = path.join(root, "docs/presentation/data/style.json");
const modules = process.env.RUNTIME_NODE_MODULES;
const python = process.env.RUNTIME_PYTHON;
const skill = process.env.PRESENTATIONS_SKILL_DIR;
const build = path.join(root, "results/presentation-build", `calibration-${Date.now()}`);
const digest = bytes => createHash("sha256").update(bytes).digest("hex");

async function main() {
  if (!modules || !python || !skill) {
    throw new Error("Configure the presentation runtime in docs/presentation/README.md");
  }

  const { Presentation, PresentationFile, FileBlob } = await import(pathToFileURL(
    path.join(modules, "@oai/artifact-tool/dist/artifact_tool.mjs")));
  const { finalizePresentation, applyPresentationChartFont } = await import(pathToFileURL(
    path.join(skill, "container_tools/artifact_tool_utils.mjs")));
  const style = JSON.parse(await fs.readFile(stylePath, "utf8"));
  const data = JSON.parse(await fs.readFile(dataPath, "utf8"));
  const inputShapes = JSON.parse(await fs.readFile(inputShapePath, "utf8"));
  const chunkSizes = JSON.parse(await fs.readFile(chunkSizePath, "utf8"));
  const chartData = JSON.parse(await fs.readFile(chartDataPath, "utf8"));
  const manifest = JSON.parse(await fs.readFile(manifestPath, "utf8"));
  for (const record of [data, inputShapes]) {
    for (const [name, expected] of Object.entries(record.source_sha256)) {
      if (digest(await fs.readFile(path.join(root, name))) !== expected) {
        throw new Error(`Regenerate publication assets after changing ${name}`);
      }
    }
  }

  if (digest(await fs.readFile(path.join(root, chunkSizes.source))) !== chunkSizes.source_sha256) {
    throw new Error("Regenerate publication assets after changing chunk-size evidence");
  }

  const originalBytes = await fs.readFile(source);
  const imported = await PresentationFile.importPptx(await FileBlob.load(source));
  const inspection = await imported.inspect({ kind: "shape,textbox", maxChars: 1000000 });
  const existing = inspection.ndjson.split("\n").filter(Boolean).map(JSON.parse);
  const replacementPrefixes = ["supporting-results-", "af-results-", "nebula-results-",
    "nebula1024-results-", "model-comparison-results-", "trace-analysis-",
    "nebula-related-work-", "matched-nebula-", "nebula-flops-"];
  const replaced = new Set(existing.filter(item => replacementPrefixes.some(
    prefix => item.name?.startsWith(prefix))).map(item => item.slideIndex));
  for (const slide of manifest.slides) {
    if (slide.charts.some(identifier => /^P0[1-6]$/.test(identifier))
        || slide.charts.some(identifier => /^(P08|P09|P10|P11)$/.test(identifier))
        || slide.native_table === "P07") {
      replaced.add(slide.number - 1);
    }
  }
  const proto = imported.toProto();
  const throughputTitle = existing.find(item => item.name === "slide-title"
    && ["Three-GPU throughput per allocated GPU-hour", "Throughput per GPU and scaling efficiency"].includes(item.text));
  if (!throughputTitle) throw new Error("Missing the retained per-GPU throughput slide");

  const slideOrder = proto.slides.map((_, index) => index)
    .filter(index => index !== throughputTitle.slideIndex);
  slideOrder.splice(12, 0, throughputTitle.slideIndex);
  const keep = slideOrder.filter(index => !replaced.has(index));
  const retained = keep.map(index => proto.slides[index]);
  const baseCount = retained.length;
  if (baseCount !== 56) throw new Error("Review the changed presentation structure before updating supporting results");
  proto.slides = retained;
  const supportingCount = 8;
  const mainCount = 20;
  for (let index = 0; index < supportingCount; index++) {
    const next = structuredClone(retained[17]);
    next.id = `supportingcalibration${index}`;
    next.index = baseCount + index;
    proto.slides.push(next);
  }
  let presentation = Presentation.load(proto);
  const shapes = (await presentation.inspect({ kind: "shape,textbox", maxChars: 1000000 }))
    .ndjson.split("\n").filter(Boolean).map(JSON.parse);

  function text(slide, value, top, options = {}) {
    const shape = slide.shapes.add({ geometry: "textbox", name: options.name ?? "calibration-explanation",
      position: { left: options.left ?? 66, top, width: options.width ?? 1148,
        height: options.height ?? 65 },
      fill: "none", line: { fill: "none", width: 0 } });
    shape.text = value;
    shape.text.style = { typeface: style.font_family, fontSize: options.size ?? 23,
      color: options.color ?? style.text_color, bold: options.bold ?? false,
      autoFit: "none", wrap: "square", alignment: options.alignment ?? "left",
      verticalAlignment: "middle", insets: 0 };
  }

  function slideBody(index, title, marker, subtitle) {
    const records = shapes.filter(item => item.slideIndex === index);
    const named = name => presentation.resolve(records.find(item => item.name === name).id);
    presentation.delete(records.filter(item => !["slide-title", "slide-number"].includes(item.name)
      && item.position?.top !== 0).map(item => item.id));
    named("slide-title").text = title;
    named("slide-number").text = `A${index - mainCount + 1}`;
    const slide = presentation.slides.items[index];
    text(slide, subtitle, 145, { name: `supporting-results-${marker}`, height: 44, size: 24 });
    return slide;
  }

  function table(slide, values, widths, options = {}) {
    const result = slide.tables.add({ rows: values.length, columns: values[0].length,
      left: 66, top: options.top ?? 205, width: 1148, height: options.height ?? 380,
      columnWidths: widths, values });
    result.borders.assign({ fill: style.table_grid_color, width: 1, style: "solid" });

    for (let row = 0; row < values.length; row++) {
      for (let column = 0; column < values[0].length; column++) {
        const cell = result.getCell(row, column);
        cell.fill = row === 0 ? style.table_heading_fill : style.background_fill;
        cell.text.style = { typeface: style.font_family, fontSize: options.size ?? 21, color: style.text_color,
          bold: row === 0, alignment: "left", verticalAlignment: "middle", wrap: "square" };
      }
    }

    result.cells.block({ row: 0, column: 0, rowCount: values.length, columnCount: values[0].length })
      .assign({ margins: { left: 10, right: 8, top: 6, bottom: 6 } });
  }

  function namedShape(slideIndex, name) {
    const record = shapes.find(item => item.slideIndex === slideIndex && item.name === name);
    if (!record) throw new Error(`Missing presentation element: slide ${slideIndex + 1}, ${name}`);
    return presentation.resolve(record.id);
  }

  for (let index = 1; index < presentation.slides.items.length; index++) {
    namedShape(index, "slide-number").text = index < mainCount
      ? String(index + 1) : `A${index - mainCount + 1}`;
  }

  namedShape(15, "slide-title").text = "Batching changes the A-minus-B time contrast";
  namedShape(15, "How the A-minus-B job-time gap changes at chunk wi").text =
    "I = (TA4 − TB4) − (TA1 − TB1), in seconds";
  namedShape(15, "scientific-caption").text =
    "Negative I means the signed A-minus-B time gap decreases at width four. Every high-profile value is negative. Natural-workload values change sign.";
  namedShape(18, "scientific-caption").text =
    "Follow-up: do effects persist across independently selected larger workloads at competitive K values?\nDo changed summaries preserve meaning?";
  namedShape(50, "Six largest observed ranges among 40 conditions, a").text =
    "Ranked among 40 conditions; displayed rows use p=3 and K=12";

  namedShape(12, "slide-title").text = "Throughput per GPU and scaling efficiency";
  const efficiencies = ["C06", "C07", "C08"].map((identifier, index) => {
    const values = chartData.charts[identifier].series
      .filter(series => series.kind === "median")
      .map(series => `${(100 * series.values[2] / 3).toFixed(1)}%`);
    return `${["Low", "Moderate", "High"][index]} ${values.join(" / ")}`;
  });
  presentation.delete(shapes.filter(item => item.slideIndex === 12
    && item.name === "scaling-efficiency-summary").map(item => item.id));
  text(presentation.slides.items[12], `E3 medians (A / B): ${efficiencies.join("; ")}`,
    584, { height: 34, size: 20, name: "scaling-efficiency-summary" });
  namedShape(12, "scientific-caption").text = "G = 3600N / (pT), in completed reports per allocated GPU-hour. Complete-job time includes startup and preparation. Scaling efficiency E = S/p uses the preceding slide's matched one-GPU baselines.";

  const styledSlides = new Set([12]);
  for (const [identifier, meta] of Object.entries(chartData.charts)) {
    if (!["N06", "N07", "N08", "N09"].includes(identifier)) continue;

    const owner = manifest.slides.find(slide => slide.charts.includes(identifier));
    const originalIndex = owner.number - 1;
    const destination = keep.indexOf(originalIndex);
    const chartIndex = owner.charts.indexOf(identifier);
    const chart = presentation.slides.items[destination].charts.items[chartIndex];
    meta.series.forEach((series, index) => {
      const colors = identifier === "N06" ? ["#003599", "#D93F00", "#607000", "#7E00B5"]
        : ["#003599", "#D93F00"];
      chart.series.getItemAt(index).line = { fill: colors[index], width: 3, style: "solid" };
    });
    styledSlides.add(destination + 1);
  }
  namedShape(11, "scientific-caption").text = "Circles identify A, triangles B; marker colours identify repetitions. Blue/orange lines show A/B medians. The dotted line marks linear scaling. Every matched repetition remains visible.";
  namedShape(34, "scientific-caption").text = "Solid blue A and orange B. Each output set repeats identically across timing repetitions. Zero can include changed text with equal overlap; these curves do not establish factuality or noninferiority.";
  const factualSlide = shapes.find(item => item.name === "slide-title"
    && item.text === "Accepted summaries contain factual errors");
  const qualityCaption = shapes.find(item => item.slideIndex === 16
    && item.name === "scientific-caption");
  namedShape(16, "scientific-caption").text = qualityCaption.text.replace(
    /appendix A\d+/i, `appendix A${factualSlide.slideIndex - mainCount + 1}`);

  namedShape(5, "scientific-caption").text = "One frozen manifest per profile; seed 42. The four realized source sets are disjoint, though natural sampling permits overlap. Natural token volume differs.";
  namedShape(6, "48 reports/run. 2,048 source tokens/chunk\nAt most ").text = "Main study: 48 reports/run; 2,048 source tokens/chunk\nAt most 256 new tokens/call, greedy decoding and natural EOS";
  const cohortList = shapes.find(item => item.slideIndex === 55 && item.name?.startsWith("Principal"));
  namedShape(55, cohortList.name).text = "Principal     fc9c2feb908d5e168fa8\nNatural        d92d0913946d2312cb8e\nExecution   2cae44c5ac95a36f61c0\nSize              146fc453b9c1518ee06b\nCompute      227ec603ab2b17f4d49c\nChunk size  e5d3e6fdb0cab112e29d\nInput shape a29b08707fe3b39580df";

  namedShape(51, "slide-title").text = "Separate sweep: chunk size at widths one and two";
  namedShape(51, "scientific-caption").text = "Separate 27-run sweep. Source length is the maximum per request; width two combines two requests. Chunk size changes generated work and final text.";
  namedShape(52, "scientific-caption").text = "Scalar medians: 391.44 s at 2,048 tokens and 177.84 s at 16,384. Fewer calls and changed text prevent an equivalent-work speedup claim. Width two at 16,384 tokens/request: OOM.";
  namedShape(54, "slide-title").text = "Width-two sweep: quality and padded-input limit";
  const chunkTable = presentation.slides.items[54].tables.items[0];
  const columnWidths = [210, 210, 190, 280, 258];
  chunkSizes.table.forEach((row, rowIndex) => {
    row.forEach((value, column) => chunkTable.cells.set(rowIndex, column, value));
  });
  columnWidths.forEach((width, column) => { chunkTable.columns.get(column).width = width; });
  const chunkExplanation = namedShape(54, "Calls and generated tokens are scalar work. ROUGE-");
  chunkExplanation.text = "Scalar work; document-macro ROUGE-L F1; width-two reserved memory.\nDashes: OOM at 16,384 + 6,853 source tokens. Separate 32,000-token scalar runs complete.";
  namedShape(54, "scientific-caption").text = "33 available pairs pass structural checks but change text; quality preservation remains inconclusive. Six required pairs are unavailable. One width-two OOM, two deferred runs.";

  let slide = slideBody(baseCount, "Input-shape calibration on 16 reports", "input-volume",
    "One timing per condition; three GPUs, K=12, FP16 and policy B");
  const volumeRows = data.tables["input-volume"].slice(1).map(row => [row[0], row[1], row[2], row[5], row[3]]);
  table(slide, [["Tokens/chunk", "Chunks/call", "Job time (s)", "Mean width", "Chunk/merge calls"], ...volumeRows],
    [210, 170, 220, 240, 308]);
  text(slide, "All twelve output pairs pass structural checks but change text. Preservation remains inconclusive. Larger chunks change generated work; these single timings do not establish an optimal setting.", 609, { height: 65, size: 21 });
  slide.speakerNotes.text = "Source: evidence/input-volume-calibration/analysis.json; original timing/configuration receipts and twelve required pairs are retained beside it. Campaign 082ad8c49ede00bd0138. Sixteen disjoint calibration reports, one timing per configuration, 204,312 source tokens. No observations are added to the 165 accepted benchmark runs. Mean width describes actual physical chunk batches; merges stay width one. ROUGE is reference overlap, not factual accuracy.";

  slide = slideBody(baseCount + 1, "Larger scalar-input calibration", "large-scalar",
    "Sixteen reports per run; a fresh 16,384-token control in the same randomized campaign");
  const scalarRows = data.tables["large-scalar"].slice(1).map(row => [row[0], row[2], row[3], row[4]]);
  table(slide, [["Tokens/chunk", "Job time (s)", "Chunk/merge calls", "Generated tokens"], ...scalarRows],
    [240, 240, 328, 340], { top: 230, height: 270, size: 24 });
  text(slide, "One timing per length at width one. Changed call counts and generated work prevent an equivalent-work speedup claim.", 520, { height: 75, size: 24 });
  text(slide, "Each larger size changes four summaries: structural checks pass, preservation remains inconclusive. Single timings do not establish a best length or larger-corpus throughput.", 613, { height: 60, size: 21 });
  slide.speakerNotes.text = `Source: evidence/large-scalar-calibration/analysis.json. Campaign ${data.large_scalar.campaign_id}. Frozen source, all original timings and configurations, and three required output pairs are retained. Every pair uses the fresh 16,384-token control from this campaign, not the earlier input-volume campaign. Acceptance: ${JSON.stringify(data.large_scalar.acceptance)}`;

  slide = slideBody(baseCount + 2, "Scalar capacity through 24,000 source tokens", "capacity",
    "Artificial inputs on every GPU; width one and 256 forced output tokens");
  table(slide, data.tables.capacity, [210, 310, 310, 318], { top: 230, height: 270, size: 24 });
  text(slide, "All three sizes passed on all three GPUs, including the longest scalar merge. Reserved memory includes allocator caching.", 520, { height: 75, size: 24 });
  text(slide, "Synthetic capacity is separate from natural-summary timing and quality. Passing width one does not establish capacity for wider batches at these lengths.", 613, { height: 60, size: 21 });
  slide.speakerNotes.text = "Source: evidence/large-scalar-capacity/manifest.json and the three unchanged original capacity proofs. Each size tests one full chunk and a 32,000-token scalar merge, forcing 256 generated tokens. Values are maxima over the three workers, in bytes divided by 2^30. These are PyTorch allocated/reserved measurements, not sampled device-memory or utilization measurements. Original raw bundles and checksums remain retained locally.";

  function inputShapeChart(target, records, categories, options) {
    const colors = ["#003599", "#D93F00", "#607000"];
    const symbols = ["circle", "square", "triangle"];
    const series = records.map((record, index) => ({
      name: record.name,
      values: record.values.map(value => Number(value.toPrecision(15))),
      xValues: record.xValues.map(value => value + [-0.08, 0, 0.08][index]),
      fill: colors[index], line: { fill: "none", width: 0 },
      marker: { symbol: symbols[index], size: 11, fill: colors[index] },
    }));
    if (options.reference) {
      series.push({ name: "No change", values: [1, 1], xValues: [-0.4, 2.4],
        line: { fill: "#787878", width: 1.3, style: "dotted" },
        marker: { symbol: "none", size: 2 } });
    }

    const chart = target.charts.add("scatter", {
      position: { left: 66, top: 205, width: 1148, height: 365 },
      series, hasLegend: true,
      legend: { position: "top", overlay: false,
        textStyle: { fontSize: 21, fill: style.text_color } },
      scatterOptions: { style: "lineWithMarkers" },
      xAxis: { min: -0.4, max: 2.4, majorUnit: 1, tickLabelPosition: "none",
        majorGridlines: null },
      yAxis: { min: 0, max: options.max, majorUnit: options.step,
        numberFormatCode: options.format,
        title: { text: options.yTitle, textStyle: { fontSize: 23 } },
        textStyle: { fontSize: 22 }, tickLabelPosition: "low",
        majorGridlines: { fill: "#DFDFDF", width: 1 } },
      chartFill: style.background_fill, plotAreaFill: style.background_fill,
      chartLine: { fill: "none", width: 0 }, plotAreaLine: { fill: "none", width: 0 },
    });
    applyPresentationChartFont(chart, { fontFamily: style.font_family });

    categories.forEach((category, index) => {
      text(target, category, 565, { left: 186 + 346 * index, width: 300,
        height: 54, size: 22, alignment: "center" });
    });
  }

  const shapeNotes = `E19. Separate randomized campaign ${inputShapes.campaign_id}: nine accepted timings, three settings and three repetitions, on the same 48 reports and 488,256 source tokens. Three GPUs, policy B, K=12, FP16, two-report FIFO window, scalar merges, natural EOS and at most 256 new tokens per call. All nine declared output comparisons pass structural checks but change text; preservation is inconclusive. Final text is stable within each setting across the three timing repetitions. Every point is retained; no failed task or missing call was found. Source: evidence/input-shape-benchmark/analysis.json, original timing/configuration/metrics receipts and independent-analysis.json. Charts use checked docs/report/data/input_shape_data.json. Small horizontal offsets separate repetitions within a setting and do not encode measurements.`;

  slide = slideBody(baseCount + 3, "Input shape: longer requests or wider batches", "shape-design",
    "Same 48 reports; three timings per setting in a separate randomized campaign");
  text(slide, "Wider tensor batches", 220, { left: 66, width: 540, size: 29, bold: true });
  text(slide, "Longer scalar input", 220, { left: 674, width: 540, size: 29, bold: true });
  for (let index = 0; index < 16; index++) {
    slide.shapes.add({ geometry: "rect", name: `input-request-${index + 1}`,
      position: { left: 66 + index * 33.5, top: 314, width: 28, height: 84 },
      fill: "#B4D5FF", line: { fill: "#003599", width: 1 } });
  }
  slide.shapes.add({ geometry: "rect", name: "long-scalar-request",
    position: { left: 674, top: 314, width: 540, height: 84 },
    fill: style.table_heading_fill, line: { fill: "#A66C00", width: 1 } });
  text(slide, "1 request × up to 32,000 tokens", 320,
    { left: 690, width: 508, height: 72, size: 25, alignment: "center" });
  text(slide, "Up to 16 requests × 2,000 source tokens", 412,
    { left: 66, width: 540, height: 70, size: 25 });
  text(slide, "46 of 48 reports need only one chunk", 412,
    { left: 674, width: 540, height: 70, size: 25 });
  text(slide, "Observed mean width: 8.34\nOnly 5 of 32 chunk batches reach width sixteen", 497,
    { left: 66, width: 540, height: 88, size: 23 });
  text(slide, "Fewer chunk and merge calls\nThe processing graph and final text change", 497,
    { left: 674, width: 540, height: 88, size: 23 });
  text(slide, "Control: 2,000 × 1. Nominal input capacity is similar; actual lengths, padding and generated work differ. Diagram widths do not encode time.", 613, { height: 65, size: 21 });
  slide.speakerNotes.text = shapeNotes;

  slide = slideBody(baseCount + 4, "Longer scalar inputs give the shortest job times", "shape-runtime",
    "Complete-job medians: 384.57 s, 221.50 s and 160.01 s, respectively");
  inputShapeChart(slide, inputShapes.runtime_series, inputShapes.runtime_categories,
    { max: 420, step: 60, format: "0", yTitle: "Complete-job time (s)" });
  text(slide, "Source tokens per chunk × maximum requests per chunk batch. All nine timings are shown; the longer setting changes inference work and final summaries.", 628, { height: 58, size: 21 });
  slide.speakerNotes.text = shapeNotes;

  slide = slideBody(baseCount + 5, "Paired timings separate the two input-shape effects", "shape-ratios",
    "Each ratio divides complete-job times from the same repetition");
  inputShapeChart(slide, inputShapes.paired_series, inputShapes.paired_categories,
    { max: 2.6, step: 0.5, format: "0.0", yTitle: "Ratio of complete-job times", reference: true });
  text(slide, "Short scalar = 2,000 × 1; short batch = 2,000 × 16; long scalar = 32,000 × 1. Ratios describe pipeline configurations with changed text, not quality-preserving speedups.", 628, { height: 58, size: 21 });
  slide.speakerNotes.text = shapeNotes + " The long-scalar / short-batch ratio is 0.719–0.737; its reciprocal is 1.357–1.391. No ratio of separate condition medians is plotted.";

  slide = slideBody(baseCount + 6, "Reduced work accompanies the longer-input result", "shape-work",
    "Logical calls and generated tokens are stable within each setting across repetitions");
  table(slide, inputShapes.table, [190, 95, 95, 95, 180, 170, 130, 193],
    { top: 220, height: 285, size: 19 });
  text(slide, "Text changes versus 2,000 × 1: 19/48 at width sixteen; 45/48 at 32,000 tokens. All nine comparisons pass structural checks; output preservation remains inconclusive.", 526, { height: 75, size: 22 });
  text(slide, "Reserved peaks: 6.67–7.14 GiB for the wide setting and 6.91 GiB for the long scalar. One-second device-memory samples can miss transient peaks.", 613, { height: 65, size: 21 });
  slide.speakerNotes.text = shapeNotes + " Table memory is the maximum reserved peak across the three timings, not allocated memory or sampled device use. Wide reserved peaks are 6.666/6.666/7.141 GiB; long scalar is 6.912 GiB each. The larger-chunk setting produces 12,019 generated tokens versus 63,580 for short scalar and 63,429 for short batch. ROUGE-L means are 0.18323, 0.18301 and 0.19462 respectively; reference overlap does not establish factuality or semantic equivalence.";

  slide = slideBody(baseCount + 7, "Throughput depends on the work being counted", "shape-throughput",
    "Complete-job rates: median [observed minimum, maximum] over three timings");
  const throughputTable = inputShapes.throughput.table
    .map(row => row.map(value => value.replaceAll("\n", " ")));
  table(slide, throughputTable, [190, 300, 300, 358], { top: 220, height: 290, size: 21 });
  text(slide, "Long scalar input completes reports faster but generates fewer tokens. These rates include startup and preparation; they do not measure GPU-kernel throughput.", 537, { height: 70, size: 23 });
  text(slide, "Every setting uses three GPUs. This study has no one-GPU baseline for scaling efficiency. Changed final text leaves output preservation inconclusive.", 625, { height: 58, size: 21 });
  slide.speakerNotes.text = shapeNotes + ` Rate definitions: ${JSON.stringify(inputShapes.throughput.formulas)}. Source-token rate is retained in shared data; rates over the same fixed source volume differ only by the complete-job denominator. Observed ranges are not confidence intervals.`;

  const inventoryCaption = shapes.find(item => item.slideIndex === 21
    && item.name === "scientific-caption");
  presentation.resolve(inventoryCaption.id).text = "Original cohorts: 129 accepted runs. Separate chunk-size (27) and input-shape (9) studies bring the total to 165. Size and weak scaling share six N48,p3 runs; calibration timings are excluded.";

  const retainedManifest = keep.map((originalIndex, index) => ({
    ...manifest.slides[originalIndex], number: index + 1,
    section: index < mainCount ? "main" : "appendix",
    ...(index === 12 ? { title: "Throughput per GPU and scaling efficiency" } : {}),
    ...(index === 15 ? { title: "Batching changes the A-minus-B time contrast" } : {}),
    ...(index >= 51 && index <= 54 ? { finding_ids: ["E18"] } : {}),
  }));
  const supporting = [
    ["Input-shape calibration on 16 reports", "L01", []],
    ["Larger scalar-input calibration", "L02", []],
    ["Scalar capacity through 24,000 source tokens", "L03", []],
    ["Input shape: longer requests or wider batches", null, []],
    ["Longer scalar inputs give the shortest job times", null, ["I01"]],
    ["Paired timings separate the two input-shape effects", null, ["I02"]],
    ["Reduced work accompanies the longer-input result", "I03", []],
    ["Throughput depends on the work being counted", "I04", []],
  ].map(([title, nativeTable, charts], index) => ({
    number: baseCount + index + 1, title, section: "appendix", charts,
    diagrams: index === 3 ? ["D11"] : [], finding_ids: index >= 3 ? ["E19"] : [],
    ...(nativeTable ? { native_table: nativeTable } : {}),
    evidence_sources: [index < 3 ? "docs/report/data/calibration_data.json"
      : "docs/report/data/input_shape_data.json"],
  }));
  manifest.slides = [...retainedManifest, ...supporting];
  manifest.diagrams = manifest.diagrams.map(diagram => ({ ...diagram,
    slide: diagram.identifier === "D11" ? baseCount + 4 : keep.indexOf(diagram.slide - 1) + 1,
  }));
  let order = [...keep.map(index => index + 1), ...Array(supportingCount).fill(0)];
  const af = await addAFResults({ presentation, manifest, order, root, Presentation,
    applyPresentationChartFont, style });
  presentation = af.presentation;
  order = af.order;

  const nebula = await addNebulaResults({ presentation, manifest, order, root, Presentation,
    applyPresentationChartFont, style });
  presentation = nebula.presentation;
  order = nebula.order;

  const followup = await addNebula1024Results({ presentation, manifest, order, root, Presentation,
    applyPresentationChartFont, style });
  presentation = followup.presentation;
  order = followup.order;

  const traces = await addTraceAnalysis({ presentation, manifest, order, root, Presentation,
    applyPresentationChartFont, style });
  presentation = traces.presentation;
  order = traces.order;

  const related = await addNebulaRelatedWork({ presentation, manifest, order, root,
    Presentation, style });
  presentation = related.presentation;
  order = related.order;

  const matched14B = await addNebula14BSnapshot({
    presentation, manifest, order, Presentation, style, applyChartFont: applyPresentationChartFont,
  });
  const flops = await addNebulaFlopEstimates({
    ...matched14B, Presentation, style, applyChartFont: applyPresentationChartFont,
  });
  presentation = flops.presentation;
  order = flops.order;

  await fs.mkdir(path.join(build, "output"), { recursive: true });
  await fs.mkdir(path.join(build, "renders"));
  await fs.writeFile(path.join(build, "original.pptx"), originalBytes);
  const candidate = path.join(build, "candidate.pptx");
  await (await PresentationFile.exportPptx(presentation)).save(candidate);
  await fs.writeFile(path.join(build, "order.json"), JSON.stringify(order));
  const native = path.join(build, "native.pptx");
  const styleOwners = [...styledSlides].map(number => {
    const sourceSlide = keep[number - 1] + 1;
    const destination = order.indexOf(sourceSlide) + 1;
    if (!destination) throw new Error("A styled source chart lost its destination");
    return destination;
  });
  execFileSync(python, [path.join(root, "scripts/preserve_chart_sources.py"), "--source", source,
    "--candidate", candidate, "--output", native, "--order", path.join(build, "order.json"),
    ...styleOwners.flatMap(number => ["--style-slide", String(number)])], { stdio: "inherit" });
  const chartOwners = [], tableOwners = [];
  presentation.slides.items.forEach((current, index) => {
    if (current.charts.items.length) chartOwners.push(index + 1);
    if (current.tables.items.length) tableOwners.push(index + 1);
  });
  const checked = path.join(build, "checked.pptx");
  await finalizePresentation({ workspaceDir: build, candidatePath: native, finalPath: checked,
    explicitTotalSlideCount: presentation.slides.items.length, pythonExecutable: python,
    materializeLiteralChartWorkbooks: true,
    nativeChartTargetApplication: "portable",
    integrityValidatorPath: path.join(skill, "container_tools/inspect_presentation_package_integrity.py"),
    layoutValidatorPath: path.join(skill, "container_tools/inspect_presentation_layout_geometry.py"),
    layoutArgs: ["--expected-slide-size-emu", "12192000,6858000", "--validate-heading-fit",
      ...tableOwners.flatMap(number => ["--require-native-table-slide", String(number)])],
    requiredNativeTableOwnerSlides: tableOwners, requiredNativeChartOwnerSlides: chartOwners,
    requiredEmbeddedWorkbookChartOwnerSlides: chartOwners.filter(number => order[number - 1] !== 0),
    fontPolicy: { basis: "reference", families: [style.font_family],
      referencePath: source, referenceSha256: digest(originalBytes) },
    verifyArtifactToolImport: true, receiptPath: path.join(build, "validation.json") });

  const final = path.join(build, "output/presentation.pptx");
  const candidateManifest = path.join(build, "slide-manifest.json");
  await fs.writeFile(candidateManifest, JSON.stringify(manifest, null, 2) + "\n");
  execFileSync(path.join(root, ".venv/bin/python"), [
    path.join(root, "scripts/update_publication_chart_design.py"),
    "--source", checked, "--output", final, "--manifest", candidateManifest,
  ], { stdio: "inherit" });
  const completed = await PresentationFile.importPptx(await FileBlob.load(final));
  for (let index = 0; index < completed.slides.items.length; index++) {
    const image = await completed.export({ slide: completed.slides.items[index], format: "png", scale: 1 });
    await fs.writeFile(path.join(build, "renders", `slide-${String(index + 1).padStart(2, "0")}.png`),
      new Uint8Array(await image.arrayBuffer()));
  }
  if (digest(await fs.readFile(source)) !== digest(originalBytes)) throw new Error("Presentation changed during the update");
  await fs.copyFile(final, source);
  await fs.writeFile(manifestPath, JSON.stringify(manifest, null, 2) + "\n");
  execFileSync(path.join(root, ".venv/bin/python"), [
    path.join(root, "scripts/check_publication.py"), "--write-register", "--chart-display",
  ], { stdio: "inherit" });
  console.log(JSON.stringify({ output: source, build, slides: completed.slides.items.length }));
}

await main().catch(error => { console.error(error.stack); process.exitCode = 1; });
