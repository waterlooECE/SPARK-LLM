import fs from "node:fs/promises";
import path from "node:path";

export async function addAFResults({ presentation, manifest, order, root, Presentation,
  applyPresentationChartFont, style }) {
  const data = JSON.parse(await fs.readFile(path.join(root, "docs/report/data/af_data.json"), "utf8"));
  const charts = data.charts;
  const proto = presentation.toProto();
  const originalCount = proto.slides.length;
  for (let index = 0; index < 4; index++) {
    const slide = structuredClone(proto.slides[17]);
    slide.id = `afresults${index}`;
    slide.index = originalCount + index;
    proto.slides.push(slide);
  }
  let updated = Presentation.load(proto);
  const shapes = (await updated.inspect({ kind: "shape,textbox", maxChars: 1000000 }))
    .ndjson.split("\n").filter(Boolean).map(JSON.parse);
  const colors = ["#003599", "#D93F00", "#607000"];
  const policyColors = { equal_count: colors, token_balanced: ["#5D0096", "#A2006E", "#115E6B"] };
  const symbols = ["circle", "square", "triangle"];

  function text(slide, value, top, options = {}) {
    const shape = slide.shapes.add({ geometry: "textbox", name: options.name ?? "af-caption",
      position: { left: options.left ?? 66, top, width: options.width ?? 1148,
        height: options.height ?? 60 }, fill: "none", line: { fill: "none", width: 0 } });
    shape.text = value;
    shape.text.style = { typeface: style.font_family, fontSize: options.size ?? 23,
      color: style.text_color, bold: options.bold ?? false, autoFit: "none", wrap: "square",
      alignment: options.align ?? "left", verticalAlignment: "middle", insets: 0 };
  }

  function body(index, title, subtitle) {
    const number = originalCount + index;
    const records = shapes.filter(item => item.slideIndex === number);
    updated.delete(records.filter(item => !["slide-title", "slide-number"].includes(item.name)
      && item.position?.top !== 0).map(item => item.id));
    updated.resolve(records.find(item => item.name === "slide-title").id).text = title;
    const slide = updated.slides.items[number];
    text(slide, subtitle, 145, { name: `af-results-${index}`, height: 44, size: 24 });
    slide.speakerNotes.text = `AF campaign ${data.campaign_id}. 54 accepted timings; 18 conditions, three repetitions. Each job: 1000 unchanged reports, three RTX 3070 GPUs, S=2048, maximum chunk width four, two-report FIFO window, scalar merges, FP16 Qwen2.5-1.5B-Instruct, natural EOS and 256-token output allowance. Three natural draws overlap: 2808 unique reports. All 63 declared comparisons structurally pass and change text; preservation inconclusive. Repetitions reproduce identical text/scores within each condition. Two interrupted attempts have successful retries; no accepted timing is excluded. Paired start gaps 1.31–1.92 h. Sources: evidence/af-natural/manifest.json, original CSVs/timing receipts, docs/report/data/af_data.json. Horizontal offsets only separate observations.`;
    return slide;
  }

  function chart(slide, identifier, options = {}) {
    const source = charts[identifier];
    const policy = options.policy ?? false;
    const left = options.left ?? 66, width = options.width ?? 1148;
    const series = source.series.map((item, index) => ({
      name: item.name, values: item.values.map(value => Number(value.toPrecision(15))),
      xValues: item.xValues.map(value => Number(value.toPrecision(15))),
      line: { fill: "none", width: 0 },
      marker: { symbol: policy ? (item.policy === "equal_count" ? "circle" : "triangle") : symbols[index % 3],
        size: options.markerSize ?? 10,
        fill: policy ? policyColors[item.policy][index % 3] : colors[index % 3] },
    }));
    const result = slide.charts.add("scatter", {
      position: { left, top: options.top ?? 205, width, height: options.height ?? 350 },
      series, hasLegend: options.legend ?? true,
      legend: { position: "top", overlay: false, textStyle: { fontSize: options.legendSize ?? 21, fill: style.text_color } },
      scatterOptions: { style: "lineWithMarkers" },
      xAxis: { min: -.5, max: source.categories.length - .5, majorUnit: 1,
        tickLabelPosition: "none", majorGridlines: null },
      yAxis: { min: options.min, max: options.max, majorUnit: options.step,
        numberFormatCode: options.format ?? "0.0",
        ...((options.yTitle ?? source.units) ? { title: { text: options.yTitle ?? source.units, textStyle: { fontSize: options.axisSize ?? 22 } } } : {}),
        textStyle: { fontSize: options.axisSize ?? 21 }, tickLabelPosition: "low",
        majorGridlines: { fill: "#DFDFDF", width: 1 } },
      chartFill: style.background_fill, plotAreaFill: style.background_fill,
      chartLine: { fill: "none", width: 0 }, plotAreaLine: { fill: "none", width: 0 },
    });
    applyPresentationChartFont(result, { fontFamily: style.font_family });
    const plotLeft = left + (options.plotLeft ?? 105);
    const plotWidth = width - (options.plotLeft ?? 105) - 20;
    source.categories.forEach((category, index) => {
      const labelWidth = plotWidth / source.categories.length;
      text(slide, category, options.labelTop ?? 552, { left: plotLeft + labelWidth * index,
        width: labelWidth, height: options.labelHeight ?? 60, size: options.labelSize ?? 20, align: "center" });
    });
  }

  let slide = body(0, "Placement gains are small on 1,000-report jobs",
    "Three natural draws; A versus B at the same K; three timings per condition");
  chart(slide, "F01", { min: -1, max: 2.5, step: .5, yTitle: "Complete-job time saved by B (%)" });
  text(slide, "B savings: −0.88% to +2.04%; 21 of 27 pairs favor B. Positive values favor B.", 625, { size: 24, height: 38 });
  text(slide, "Three GPUs; 2,048-token chunks; width four. All declared pairs change text; output preservation is inconclusive.", 668, { size: 20, height: 38 });

  slide = body(1, "Throughput does not rise consistently with K",
    "Whole-job throughput includes startup and preparation; resource count stays at three GPUs");
  for (let index = 0; index < 3; index++) {
    text(slide, `AF0${index + 1}`, 199, { left: 66 + index * 390, width: 368, height: 32, size: 25, bold: true, align: "center" });
    chart(slide, `F0${index + 2}`, { left: 55 + index * 390, width: 380, top: 270, height: 295,
      min: 250, max: 265, step: 5, format: "0", yTitle: index === 0 ? "Reports / allocated GPU-hour" : "",
      legend: false, policy: true, axisSize: 20, labelSize: 21, plotLeft: index === 0 ? 92 : 60, labelTop: 560 });
  }
  data.charts.F02.series.forEach((item, index) => {
    const color = policyColors[item.policy][index % 3];
    const marker = item.policy === "equal_count" ? "ellipse" : "triangle";
    slide.shapes.add({ geometry: marker, name: `af-policy-legend-${index}`, position: { left: 137 + index * 169, top: 244, width: 12, height: 12 }, fill: color, line: { fill: color, width: 1 } });
    text(slide, item.name, 234, { left: 157 + index * 169, width: 130, height: 30, size: 20 });
  });
  text(slide, "Spark partitions K", 610, { align: "center", size: 22, height: 30 });
  text(slide, "Condition medians: 254.82–262.24 reports per allocated GPU-hour. Axes start at 250 to show small differences.", 650, { size: 22, height: 48 });

  slide = body(2, "AF output preservation remains inconclusive",
    "63 declared pairs: 27 same-K A/B plus 36 within-policy K3-to-K12 or K3-to-K48");
  chart(slide, "F05", { width: 554, min: 155, max: 205, step: 10, format: "0", yTitle: "Changed summaries / 1,000", labelSize: 16, plotLeft: 98 });
  chart(slide, "F06", { left: 650, width: 564, min: -.001, max: .0005, step: .0005, format: "0.0000", yTitle: "Paired mean ROUGE-L change", labelSize: 16, plotLeft: 130 });
  text(slide, "164–197 summaries change per pair. Small ROUGE shifts do not establish equivalence.", 623, { size: 22, height: 40 });
  text(slide, "Each condition repeats identical text and scores. Factual consistency is unmeasured.", 668, { size: 20, height: 38 });

  slide = body(3, "AF completion tails vary across draws and repetitions",
    "All 54 native-task observations; the tail is not physical GPU idle time");
  chart(slide, "F07", { min: 0, max: 180, step: 30, format: "0", policy: true,
    yTitle: "Final-worker-only interval (s)", legendSize: 20 });
  text(slide, "Within-condition job-time ranges: 0.10–2.59% of the median. No accepted timing is excluded.", 625, { size: 23, height: 38 });
  text(slide, "A/B starts are 1.31–1.92 hours apart. Small runtime effects remain exposed to temporal confounding.", 670, { size: 20, height: 38 });

  function replace(index, name, value) {
    const shape = shapes.find(item => item.slideIndex === index && item.name === name);
    if (!shape) throw new Error(`Missing retained slide element: ${index + 1}/${name}`);
    updated.resolve(shape.id).text = value;
  }
  const named = (index, prefix) => shapes.find(item => item.slideIndex === index && item.name?.startsWith(prefix));
  updated.resolve(named(18, "One model,").id).text = "One model; earlier 16–48-report workloads and three 1,000-report draws\nThe larger draws overlap and test only p=3, width four";
  updated.resolve(named(17, "The competitive K=3").id).text = "K=3 remains a competitive baseline. The larger natural draws\nshow small placement effects at width four, without a uniform best K.";
  updated.resolve(named(19, "A at K=3").id).text = "Larger natural draws: B savings −0.88% to +2.04%\nThroughput does not rise consistently with K.";
  updated.resolve(named(19, "Native baseline").id).text = "Larger workloads";
  updated.resolve(named(6, "48 reports/run.").id).text = "Earlier main study: 48 reports; AF: 1,000 reports/run\n2,048 source tokens/chunk; at most 256 new tokens/call";
  replace(18, "scientific-caption", "The larger natural draws test placement at fixed p=3 and width four. Their small effects do not establish a general placement benefit. Meaning preservation of changed summaries remains unresolved.");
  const inventory = shapes.find(item => item.slideIndex === 21 && item.name === "scientific-caption");
  if (inventory) updated.resolve(inventory.id).text = "Earlier cohorts: 165 accepted timings. AF adds 54 jobs on 1,000-report natural draws, giving 219 across eight cohorts. Calibration timings remain separate.";

  const evidenceList = shapes.find(item => item.name?.startsWith("Principal     "));
  if (!evidenceList) throw new Error("Missing the retained campaign evidence list");

  const evidenceShape = updated.resolve(evidenceList.id);
  evidenceShape.text = [...evidenceList.text.split("\n").filter(line => !line.startsWith("AF natural")),
    `AF natural  ${data.campaign_id}`].join("\n");
  evidenceShape.position = { left: 66, top: 400, width: 1148, height: 200 };
  evidenceShape.text.style = { typeface: style.font_family, fontSize: 24,
    color: style.text_color, autoFit: "none", wrap: "square", insets: 0 };

  const newManifest = [
    ["Placement gains are small on 1,000-report jobs", ["F01"], ["E20"]],
    ["Throughput does not rise consistently with K", ["F02", "F03", "F04"], ["E20"]],
    ["AF output preservation remains inconclusive", ["F05", "F06"], ["E21"]],
    ["AF completion tails vary across draws and repetitions", ["F07"], ["E20"]],
  ].map(([title, charts, finding_ids]) => ({ title, charts, finding_ids, diagrams: [],
    evidence_sources: ["docs/report/data/af_data.json"] }));
  const indices = [...Array(18).keys(), originalCount, originalCount + 1,
    ...Array.from({ length: originalCount - 18 }, (_, i) => i + 18), originalCount + 2, originalCount + 3];
  const entries = [...manifest.slides, ...newManifest];
  const allSlides = updated.toProto();
  const beforeOrder = allSlides.slides;
  allSlides.slides = indices.map((index, number) => ({ ...beforeOrder[index], index: number }));
  updated = Presentation.load(allSlides);
  manifest.slides = indices.map((index, number) => ({ ...entries[index], number: number + 1,
    section: number < 22 ? "main" : "appendix" }));
  manifest.diagrams = manifest.diagrams.map(diagram => ({ ...diagram, slide: indices.indexOf(diagram.slide - 1) + 1 }));
  const renumber = (await updated.inspect({ kind: "shape,textbox", maxChars: 1000000 })).ndjson.split("\n").filter(Boolean).map(JSON.parse);
  for (const shape of renumber.filter(item => item.name === "slide-number")) {
    updated.resolve(shape.id).text = shape.slideIndex < 22 ? String(shape.slideIndex + 1) : `A${shape.slideIndex - 21}`;
  }
  return { presentation: updated, manifest, order: indices.map(index => index < order.length ? order[index] : 0) };
}
