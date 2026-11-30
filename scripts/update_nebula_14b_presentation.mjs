import fs from "node:fs/promises";
import path from "node:path";
import { createHash } from "node:crypto";
import { execFileSync } from "node:child_process";
import { fileURLToPath, pathToFileURL } from "node:url";
import { addTraceAnalysis } from "./nebula_trace_presentation.mjs";
import { addNebulaRelatedWork, isNebulaRelatedWorkComparison } from "./nebula_related_work_presentation.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const deck = path.join(root, "docs/presentation/presentation.pptx");
const manifestPath = path.join(root, "docs/presentation/data/slide-manifest.json");
const source = "docs/report/data/nebula_14b_data.json";
const flopSource = "docs/report/data/nebula_flop_data.json";
const digest = bytes => createHash("sha256").update(bytes).digest("hex");
const colors = { "1.5B": "#003599", "7B": "#D93F00", "14B": "#00765B" };
const titles = [
  "Matched Nebula model cohorts",
  "Job time and speedup across model sizes",
  "Generated work and GPU memory across model sizes",
  "Stopping outcomes and reference overlap",
];
const earlierTitles = [
  "Matched Experiment 9 model cohorts",
  "Matched 14B job time and speedup",
  "Matched 14B work and GPU memory",
  "Matched 1.5B and 7B model cohorts",
  "Batching helps 7B more; 1.5B remains faster",
  "Stopping outcomes and reference overlap differ",
  "Generated work and reserved GPU memory",
];
const groups = [[], ["P01", "P02"], ["P03", "P04"], ["P05", "P06"]];

function addText(slide, style, name, text, top, height, fontSize, placement = {}) {
  const shape = slide.shapes.add({
    name, geometry: "textbox",
    position: { left: placement.left ?? 66, top, width: placement.width ?? 1148, height },
    fill: "none", line: { fill: "none", width: 0 },
  });
  shape.text = text;
  shape.text.style = {
    typeface: style.font_family, fontSize, color: style.text_color,
    autoFit: "none", wrap: "square", verticalAlignment: "middle", insets: 0,
  };
}

function addChart(slide, style, input, left, options, applyChartFont) {
  const chart = slide.charts.add("scatter", {
    position: { left, top: 208, width: 547, height: 360 },
    series: input.series.map(series => ({
      name: series.name, xValues: series.xValues, values: series.values,
      line: {
        fill: colors[series.model], width: 2,
        style: series.arm === "scalar" ? "dotted" : "solid",
      },
      marker: {
        symbol: "circle", size: 6,
        fill: series.arm === "scalar" ? "#FFFFFF" : colors[series.model],
        line: { fill: colors[series.model], width: 1, style: "solid" },
      },
    })),
    hasLegend: false, scatterOptions: { style: "lineWithMarkers" },
    xAxis: {
      min: 0, max: options.xMax ?? 16, majorUnit: options.xStep ?? 4,
      numberFormatCode: "0",
      title: {
        text: options.xLabel ?? "Chunk width or scalar tokens / 2,048",
        textStyle: { fontSize: 18 },
      },
      textStyle: { fontSize: 18 }, majorGridlines: null,
    },
    yAxis: {
      min: options.min ?? 0, max: options.max, majorUnit: options.step, numberFormatCode: options.format,
      title: { text: options.label, textStyle: { fontSize: 18 } },
      textStyle: { fontSize: 18 }, majorGridlines: { fill: "#DFDFDF", width: 1 },
    },
    chartFill: style.background_fill, plotAreaFill: style.background_fill,
    chartLine: { fill: "none", width: 0 }, plotAreaLine: { fill: "none", width: 0 },
  });
  applyChartFont(chart, { fontFamily: style.font_family });
}

function addEndpointTable(slide, style, values) {
  const table = slide.tables.add({
    rows: values.length, columns: values[0].length,
    left: 66, top: 205, width: 1148, height: 361,
    columnWidths: [120, 185, 150, 160, 182, 170, 181], values,
  });
  table.borders.assign({ fill: style.table_grid_color, width: 1, style: "solid" });
  for (const [row, valuesRow] of values.entries()) {
    for (const column of valuesRow.keys()) {
      const cell = table.getCell(row, column);
      cell.fill = row === 0 ? style.table_heading_fill : style.background_fill;
      cell.text.style = { typeface: style.font_family, fontSize: 20,
        color: style.text_color, bold: row === 0, alignment: "left",
        verticalAlignment: "middle", wrap: "square" };
    }
  }
  table.cells.block({ row: 0, column: 0, rowCount: values.length, columnCount: values[0].length })
    .assign({ margins: { left: 8, right: 6, top: 3, bottom: 3 } });
}

export async function addNebula14BSnapshot({
  presentation, manifest, order: previousOrder, style, Presentation, applyChartFont,
}) {
  const data = JSON.parse(await fs.readFile(path.join(root, source)));
  const proto = presentation.toProto();
  const existing = manifest.slides;
  const replacedTitles = new Set([...titles, ...earlierTitles]);
  const template = existing.findIndex(item => item.title === "Interpreting the complete-job effects");
  const firstOld = existing.findIndex(item => replacedTitles.has(item.title));
  const anchor = firstOld >= 0 ? firstOld
    : existing.findIndex(item => item.title === "Source length and report latency");
  if (template < 0 || anchor < 0) {
    throw new Error("The existing matched-model slides could not be located");
  }

  const count = proto.slides.length;
  for (const index of titles.keys()) {
    const slide = structuredClone(proto.slides[template]);
    slide.id = `nebulafourteencomparison${index}`;
    slide.index = count + index;
    proto.slides.push(slide);
  }

  let updated = Presentation.load(proto);
  const objects = (await updated.inspect({ kind: "shape,textbox,chart", maxChars: 3000000 }))
    .ndjson.split("\n").filter(Boolean).map(JSON.parse);
  const caps = [
    [
      "All values are condition medians. Cap counts use one verified set of 500 summaries.",
      "The 30,720-token scalar setting gives the shortest job time for all three models.",
    ],
    [
      "Width 15 paired speedup is 1.46×, 1.75× and 1.77× for 1.5B, 7B and 14B.",
      "14B reaches 1.70× at width 8 and 3.08× with 30,720-token scalar inputs.",
    ],
    [
      "Long scalar inputs reduce generated work by 79.1%, 80.6% and 83.1%, respectively.",
      "For 14B, width 12 → 15 saves 0.55% of median time and raises reserve from 36.59 to 39.26 GiB.",
    ],
    [
      "Short scalar cap hits are 98, 15 and 1 out of 500 for 1.5B, 7B and 14B.",
      "ROUGE-L tracks reference overlap. Final cap hits describe stopping behavior.",
    ],
  ];
  const axes = {
    P01: { label: "Complete-job time (h)", max: 6, step: 2, format: "0" },
    P02: { label: "Within-model speedup", max: 4, step: 1, format: "0.0" },
    P03: { label: "Generated tokens (millions)", max: 1.5, step: 0.5, format: "0.0" },
    P04: { label: "Peak reserved GPU memory (GiB)", max: 45, step: 15, format: "0" },
    P05: { label: "ROUGE-L F1", min: 0.18, max: 0.22, step: 0.01, format: "0.00" },
    P06: { label: "Final calls reaching cap (%)", max: 25, step: 5, format: "0" },
  };
  const notes = [
    "Timings use a matched workload and execution settings on one physical GPU.",
    "Condition medians. Speedup pairs each run with the scalar baseline for the same model and repetition.",
    "Memory records the PyTorch allocator reserve.",
    "All 45 output comparisons per model passed structural validation. Relative output preservation was inconclusive.",
  ];

  for (const [index, title] of titles.entries()) {
    const newIndex = count + index;
    const slide = updated.slides.items[newIndex];
    const records = objects.filter(item => item.slideIndex === newIndex);
    const titleObject = records.find(item => item.name === "slide-title");
    const content = records.filter(item => !["slide-title", "slide-number"].includes(item.name)
      && item.position?.top !== 0);
    updated.delete(content.map(item => item.id));
    updated.resolve(titleObject.id).text = title;

    if (index === 0) {
      addText(slide, style, "matched-nebula-legend",
        "99 accepted jobs on the same 500 GovReport documents and one GPU.",
        135, 55, 22);
      addEndpointTable(slide, style, data.table);
    } else {
      addText(slide, style, "matched-nebula-legend",
        "Blue 1.5B, orange 7B, green 14B. Solid lines show batching and dotted lines show scalar inputs.",
        135, 55, 22);
      for (const [column, identifier] of groups[index].entries()) {
        addChart(slide, style, data.charts[identifier], column === 0 ? 66 : 650,
          axes[identifier], applyChartFont);
      }
    }
    addText(slide, style, "comparison-result", caps[index][0], 573, 39, 23);
    addText(slide, style, "comparison-context", caps[index][1], 614, 38, 23);
    addText(slide, style, "comparison-method", notes[index], 657, 32, 18);
    slide.speakerNotes.text = [
      `E28. Editable source: ${source}.`,
      "Same ordered 500 GovReport reports and one physical GPU. FP16/SDPA, K=12,",
      "two reports in flight, scalar merges and a 1,024-token output cap.",
      "Three timing repetitions per model and condition. The 14B width-eight median is 11,432 seconds.",
      "Speedups pair within checkpoint and repetition. Absolute time ratios compare separate cohort medians.",
      "Long scalar chunks change the calls and generated work. Allocator reserve is a PyTorch metric.",
      "All 45 declared output comparisons per model passed structural validation. Relative output preservation was inconclusive.",
    ].join(" ");
  }

  const entries = [...existing, ...titles.map((title, index) => ({
    title, section: "main", finding_ids: ["E28"], charts: groups[index],
    ...(index === 0 ? { native_table: "P07" } : {}),
    diagrams: [], evidence_sources: [source],
  }))];
  const order = existing.map((_, index) => index)
    .filter(index => !replacedTitles.has(existing[index].title));
  const insertion = order.findIndex(index => index >= anchor);
  order.splice(insertion, 0, ...titles.map((_, index) => count + index));
  const result = updated.toProto();
  result.slides = order.map((index, number) => ({ ...result.slides[index], index: number }));
  updated = Presentation.load(result);
  manifest.slides = order.map((index, number) => ({ ...entries[index], number: number + 1 }));
  manifest.diagrams = manifest.diagrams.map(item => ({ ...item, slide: order.indexOf(item.slide - 1) + 1 }));

  let appendix = 0;
  const labels = (await updated.inspect({ kind: "shape,textbox", maxChars: 3000000 }))
    .ndjson.split("\n").filter(Boolean).map(JSON.parse);
  const numbers = new Map(manifest.slides.map(item => [
    item.number, item.section === "main" ? String(item.number) : `A${++appendix}`,
  ]));
  for (const label of labels.filter(item => item.name === "slide-number")) {
    updated.resolve(label.id).text = numbers.get(label.slideIndex + 1);
  }

  const inventory = labels.find(item => item.text?.startsWith("Ecetesla cohorts: 219 accepted timings.")
    || item.text?.startsWith("Ecetesla contributes 219 accepted timings."));
  if (inventory) {
    updated.resolve(inventory.id).text =
      "Ecetesla contributes 219 accepted timings. The Nebula study compares 1.5B, 7B and 14B "
      + "on the same 500 reports and one Nebula GPU.";
  }

  return {
    presentation: updated, manifest,
    order: order.map(index => index < count ? previousOrder[index] : 0),
  };
}

export async function addNebulaFlopEstimates({
  presentation, manifest, order: previousOrder, style, Presentation, applyChartFont,
}) {
  const data = JSON.parse(await fs.readFile(path.join(root, flopSource)));
  const specifications = [
    {
      title: "Estimated generation throughput",
      before: isNebulaRelatedWorkComparison,
      charts: ["P08", "P09"],
      axis: { label: "Generation rate (TFLOP/s)", max: 35, step: 5, format: "0" },
      result: "At 30,720 tokens, estimates reach 10.3, 19.6 and 29.4 TFLOP/s, respectively.",
      method: "Logical FLOPs divided by summed generation time, counting each physical batch once.",
    },
    {
      title: "Estimated arithmetic per job",
      before: "Sources for the Nebula comparison",
      charts: ["P10", "P11"],
      axis: { label: "Work (% of own baseline)", min: 85, max: 105, step: 5, format: "0" },
      result: "At 30,720 tokens, estimated work stays within 1% for 1.5B and 14B and falls 8.3% for 7B.",
      method: "Each model’s 2,048-token, width-one median equals 100%.",
    },
  ];
  const existing = manifest.slides;
  const template = existing.findIndex(item => item.title === "Interpreting the complete-job effects");
  const anchors = specifications.map(spec => existing.findIndex(slide => {
    if (typeof spec.before === "function") return spec.before(slide.title);

    return slide.title === spec.before;
  }));
  if (template < 0 || anchors.some(index => index < 0)) {
    throw new Error("The FLOP estimate slide template or insertion points are missing");
  }

  const proto = presentation.toProto();
  const count = proto.slides.length;
  for (const index of specifications.keys()) {
    const slide = structuredClone(proto.slides[template]);
    slide.id = `nebulaflops${index}`;
    slide.index = count + index;
    proto.slides.push(slide);
  }

  let updated = Presentation.load(proto);
  const objects = (await updated.inspect({ kind: "shape,textbox,chart", maxChars: 3000000 }))
    .ndjson.split("\n").filter(Boolean).map(JSON.parse);
  for (const [index, spec] of specifications.entries()) {
    const slideIndex = count + index;
    const slide = updated.slides.items[slideIndex];
    const records = objects.filter(item => item.slideIndex === slideIndex);
    const content = records.filter(item => !["slide-title", "slide-number"].includes(item.name)
      && item.position?.top !== 0);
    updated.delete(content.map(item => item.id));
    updated.resolve(records.find(item => item.name === "slide-title").id).text = spec.title;

    addText(slide, style, "nebula-flops-legend",
      "Blue 1.5B, orange 7B, green 14B. Points mark condition medians.", 130, 32, 22);
    for (const [column, identifier] of spec.charts.entries()) {
      const left = column === 0 ? 66 : 650;
      const chart = data.charts[identifier];
      const xAxis = column === 0
        ? { xLabel: "Requested chunk batch width" }
        : { xLabel: "Source tokens per chunk (×1,024)", xMax: 32, xStep: 8 };
      addText(slide, style, `nebula-flops-panel-${column}`, chart.title, 170, 30, 22,
        { left, width: 547 });
      addChart(slide, style, chart, left, { ...spec.axis, ...xAxis }, applyChartFont);
    }
    addText(slide, style, "nebula-flops-result", spec.result, 573, 39, 23);
    addText(slide, style, "nebula-flops-method", spec.method, 614, 38, 20);
    addText(slide, style, "nebula-flops-limit",
      "Estimates describe logical arithmetic. GPU utilization was unmeasured.", 657, 32, 18);
    slide.speakerNotes.text = [
      `E28. Editable source: ${flopSource}.`,
      "Condition medians use all 99 accepted jobs across the two sweeps.",
      "Each multiply-add counts as two FLOPs. The model counts the major matrix operations",
      "using formatted prompt lengths and generated tokens for both chunks and merges.",
      "The estimate excludes padding and inactive post-EOS slots.",
    ].join(" ");
  }

  const replaced = new Set(specifications.map(item => item.title));
  const order = existing.flatMap((item, index) => {
    const insertion = anchors.indexOf(index);
    if (insertion >= 0) return [count + insertion, index];
    return replaced.has(item.title) ? [] : [index];
  });
  const entries = [...existing, ...specifications.map((spec, index) => ({
    title: spec.title, section: index === 0 ? "main" : "appendix",
    finding_ids: ["E28"], charts: spec.charts, diagrams: [], evidence_sources: [flopSource],
  }))];
  const result = updated.toProto();
  result.slides = order.map((index, number) => ({ ...result.slides[index], index: number }));
  updated = Presentation.load(result);
  manifest.slides = order.map((index, number) => ({ ...entries[index], number: number + 1 }));
  manifest.diagrams = manifest.diagrams.map(item => ({ ...item, slide: order.indexOf(item.slide - 1) + 1 }));

  let appendix = 0;
  const numbers = manifest.slides.map(item =>
    item.section === "main" ? String(item.number) : `A${++appendix}`);
  const labels = (await updated.inspect({ kind: "shape,textbox", maxChars: 3000000 }))
    .ndjson.split("\n").filter(Boolean).map(JSON.parse);
  for (const label of labels.filter(item => item.name === "slide-number")) {
    updated.resolve(label.id).text = numbers[label.slideIndex];
  }

  return {
    presentation: updated, manifest,
    order: order.map(index => index < count ? previousOrder[index] : 0),
  };
}

async function main() {
  const modules = process.env.RUNTIME_NODE_MODULES;
  const python = process.env.RUNTIME_PYTHON;
  const skill = process.env.PRESENTATIONS_SKILL_DIR;
  if (!modules || !python || !skill || !process.argv[2]) {
    throw new Error("Set the presentation runtime and pass a new build directory");
  }

  const build = path.resolve(process.argv[2]);
  await fs.mkdir(build);
  await fs.mkdir(path.join(build, "output"));
  const { Presentation, PresentationFile, FileBlob } = await import(pathToFileURL(
    path.join(modules, "@oai/artifact-tool/dist/artifact_tool.mjs"),
  ));
  const { finalizePresentation, applyPresentationChartFont } = await import(pathToFileURL(
    path.join(skill, "container_tools/artifact_tool_utils.mjs"),
  ));
  const initialDeck = await fs.readFile(deck);
  const initialManifest = await fs.readFile(manifestPath);
  const style = JSON.parse(await fs.readFile(path.join(root, "docs/presentation/data/style.json")));
  const presentation = await PresentationFile.importPptx(await FileBlob.load(deck));
  const initial = {
    presentation, manifest: JSON.parse(initialManifest), style, root,
    order: presentation.slides.items.map((_, index) => index + 1),
    Presentation, applyPresentationChartFont, applyChartFont: applyPresentationChartFont,
  };
  let comparison = initial;
  if (!process.argv.includes("--flops-only")) {
    const traced = await addTraceAnalysis(initial);
    const related = await addNebulaRelatedWork({ ...initial, ...traced });
    comparison = await addNebula14BSnapshot({ ...initial, ...related });
  }
  const result = await addNebulaFlopEstimates({
    ...initial, ...comparison,
  });
  const changed = result.order.flatMap((original, index) => original ? [] : [index + 1]);
  const chartOwners = changed.filter(number => result.manifest.slides[number - 1].charts.length);
  const tableOwners = changed.filter(number => result.manifest.slides[number - 1].native_table);
  const orderFile = path.join(build, "order.json");
  await fs.writeFile(orderFile, JSON.stringify(result.order));
  const candidate = path.join(build, "candidate.pptx");
  await (await PresentationFile.exportPptx(result.presentation)).save(candidate);
  const native = path.join(build, "native.pptx");
  execFileSync(python, [path.join(root, "scripts/preserve_chart_sources.py"),
    "--source", deck, "--candidate", candidate, "--output", native, "--order", orderFile],
    { stdio: "inherit" });

  const final = path.join(build, "output/presentation.pptx");
  await finalizePresentation({
    workspaceDir: build, candidatePath: native, finalPath: final, pythonExecutable: python,
    explicitTotalSlideCount: result.manifest.slides.length,
    materializeLiteralChartWorkbooks: true, nativeChartTargetApplication: "portable",
    integrityValidatorPath: path.join(skill, "container_tools/inspect_presentation_package_integrity.py"),
    layoutValidatorPath: path.join(skill, "container_tools/inspect_presentation_layout_geometry.py"),
    layoutArgs: ["--expected-slide-size-emu", "12192000,6858000", "--validate-heading-fit",
      ...tableOwners.flatMap(number => ["--require-native-table-slide", String(number)])],
    requiredNativeChartOwnerSlides: chartOwners,
    requiredNativeTableOwnerSlides: tableOwners,
    fontPolicy: { basis: "reference", families: [style.font_family], referencePath: deck,
      referenceSha256: digest(initialDeck) },
    verifyArtifactToolImport: true, receiptPath: path.join(build, "validation.json"),
  });
  const completed = await PresentationFile.importPptx(await FileBlob.load(final));
  for (const number of changed) {
    const slide = completed.slides.items[number - 1];
    const image = await completed.export({ slide, format: "png", scale: 1 });
    await fs.writeFile(path.join(build, `slide-${number}.png`), new Uint8Array(await image.arrayBuffer()));
  }

  if (digest(await fs.readFile(deck)) !== digest(initialDeck)
      || digest(await fs.readFile(manifestPath)) !== digest(initialManifest)) {
    throw new Error("The maintained presentation changed during the update");
  }
  await fs.writeFile(path.join(build, "slide-manifest.json"), JSON.stringify(result.manifest, null, 2) + "\n");
  console.log(JSON.stringify({ final, slides: changed }));
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  await main().catch(error => { console.error(error.stack); process.exitCode = 1; });
}
