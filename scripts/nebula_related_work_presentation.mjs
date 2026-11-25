import fs from "node:fs/promises";
import path from "node:path";
import { createHash } from "node:crypto";

const GROUP = "nebula-related-work";
export const NEBULA_RELATED_WORK_TITLE = "Related work on chunking and batching";
const EARLIER_RELATED_WORK_TITLE = "GPU batching in related experiments";
const BENCHMARK_DATA = "docs/report/data/nebula_14b_data.json";
const SOURCES = [
  "docs/report/evidence-map.md",
  "docs/report/references.bib",
  BENCHMARK_DATA,
  "docs/report/data/trace_analysis_data.json",
];
const REFERENCES = [
  {
    key: "lin2024parrot",
    citation: "Lin et al. Parrot: Efficient Serving of LLM-based Applications with Semantic Variable.",
    location: "OSDI 2024. Section 8.2, Figure 14.",
    url: "https://www.usenix.org/conference/osdi24/presentation/lin-chaofan",
  },
  {
    key: "dundar2025chunking",
    citation: "Dündar et al. Performance Analysis of Text Chunking Methods for LLM-Based Document Summarization.",
    location: "IEEE UBMK 2025. Sections III–IV, Table I.",
    url: "https://doi.org/10.1109/UBMK67458.2025.11206896",
  },
  {
    key: "guldogan2026multibin",
    citation: "Guldogan et al. Multi-Bin Batching for Increasing LLM Inference Throughput.",
    location: "ACM TOMPECS 2026. Section 7, Figure 8.",
    url: "https://doi.org/10.1145/3843225",
  },
  {
    key: "recasens2025memorygap",
    citation: "Recasens et al. Mind the Memory Gap: Unveiling GPU Bottlenecks in Large-Batch LLM Inference.",
    location: "IEEE CLOUD 2025. Sections IV–V, Figures 2 and 7.",
    url: "https://doi.org/10.1109/CLOUD67622.2025.00036",
  },
];

export function isNebulaRelatedWorkComparison(title) {
  return title === NEBULA_RELATED_WORK_TITLE || title === EARLIER_RELATED_WORK_TITLE;
}

function median(values) {
  const ordered = [...values].sort((left, right) => left - right);
  return ordered[Math.floor(ordered.length / 2)];
}

function modelSummary(runs, model) {
  const condition = identifier => runs.filter(row => row.model === model
    && row.condition_id === identifier);
  const width12 = condition("s2048-b12");
  const width15 = condition("s2048-b15");
  const baseline = condition("s2048-b1");
  const longest = condition("s30720-b1");

  for (const rows of [width12, width15, baseline, longest]) {
    if (rows.length !== 3) throw new Error(`Incomplete related-work timing source for ${model}`);
  }

  return {
    batchSpeedup: median(width15.map(row => row.paired_speedup)),
    scalarSpeedup: median(longest.map(row => row.paired_speedup)),
    plateauPercent: 100 * (1 - median(width15.map(row => row.complete_job_seconds))
      / median(width12.map(row => row.complete_job_seconds))),
    generatedReductionPercent: 100 * (1 - longest[0].generated_tokens / baseline[0].generated_tokens),
  };
}

export async function addNebulaRelatedWork({ presentation, manifest, order, root,
  Presentation, style }) {
  const payload = JSON.parse(await fs.readFile(path.join(root, BENCHMARK_DATA), "utf8"));

  for (const [name, expected] of Object.entries(payload.source_sha256)) {
    const bytes = await fs.readFile(path.join(root, name));
    if (createHash("sha256").update(bytes).digest("hex") !== expected) {
      throw new Error(`Related-work publication source changed: ${name}`);
    }
  }

  const report = JSON.parse(await fs.readFile(
    path.join(root, "evidence/nebula-14b-comparison-run33/comparison.json"), "utf8"));
  if (report.runs.length !== 99) {
    throw new Error("The related-work slides require all three completed Nebula cohorts");
  }
  const models = ["1.5B", "7B", "14B"].map(model => modelSummary(report.runs, model));
  const valuesByModel = (field, digits, unit) => models
    .map(model => model[field].toFixed(digits) + unit).join(" / ");

  const source = presentation.toProto();
  const keep = manifest.slides.map((slide, index) => ({ slide, index }))
    .filter(item => item.slide.publication_group !== GROUP);
  const entries = keep.map(item => item.slide);
  const sourceOrder = keep.map(item => order[item.index]);
  source.slides = keep.map((item, index) => ({ ...source.slides[item.index], index }));
  const template = entries.findIndex(slide => slide.title === "Interpreting the complete-job effects");
  const insertion = entries.findIndex(slide => slide.title === "Limitations and follow-up questions");
  if (template < 0 || insertion < 0) throw new Error("Missing the related-work template or main-talk boundary");

  const count = source.slides.length;
  for (let index = 0; index < 3; index++) {
    const slide = structuredClone(source.slides[template]);
    slide.id = `nebularelatedwork${index}`;
    slide.index = count + index;
    source.slides.push(slide);
  }
  let updated = Presentation.load(source);
  const shapes = (await updated.inspect({ kind: "shape,textbox", maxChars: 2000000 }))
    .ndjson.split("\n").filter(Boolean).map(JSON.parse);
  const citations = REFERENCES.map(reference => `${reference.citation} ${reference.location} ${reference.url}`).join("\n");
  const notes = `Sources: ${SOURCES.join(", ")}. ${citations}\n`
    + "Parrot identifies a document’s parallel chunk requests as a group and schedules "
    + "them before the dependent merge. Dündar et al. compare four segmentation methods "
    + "on GovReport and Bill Summary US, concatenating partial summaries. Our scalar "
    + "sweep changes the nonoverlapping chunk limit and uses model-based merges. "
    + "Multi-Bin Batching groups requests by predicted output length. On Dolly, it "
    + "improves generated-token throughput over fixed batching in request order, while "
    + "the continuous baseline stays faster. Recasens et al. identify memory-bandwidth "
    + "saturation with GPU profiling. Our measured plateau is a complete-job effect. "
    + "Peak reserved memory measures allocator capacity, and our experiment did not "
    + "measure bandwidth. "
    + "Different workloads, hardware, and timing methods limit direct numerical comparisons.";

  function text(slide, value, top, options = {}) {
    const shape = slide.shapes.add({ geometry: "textbox",
      name: `${GROUP}-${options.name ?? "caption"}`,
      position: { left: options.left ?? 66, top, width: options.width ?? 1148,
        height: options.height ?? 60 }, fill: "none", line: { fill: "none", width: 0 } });
    shape.text = value;
    shape.text.style = { typeface: style.font_family, fontSize: options.size ?? 24,
      color: style.text_color, bold: options.bold ?? false, autoFit: "none",
      wrap: "square", verticalAlignment: "middle", insets: 0 };
  }

  function body(index, title, subtitle) {
    const records = shapes.filter(item => item.slideIndex === count + index);
    updated.delete(records.filter(item => !["slide-title", "slide-number"].includes(item.name)
      && item.position?.top !== 0).map(item => item.id));
    updated.resolve(records.find(item => item.name === "slide-title").id).text = title;
    const slide = updated.slides.items[count + index];
    text(slide, subtitle, 140, { size: 23, height: 50 });
    slide.speakerNotes.text = notes;
    return slide;
  }

  let slide = body(0, NEBULA_RELATED_WORK_TITLE,
    "How four studies relate to Experiment 9");
  const values = [
    ["Work", "What the paper studies", "What Experiment 9 measures"],
    [
      "Parrot\nOSDI 2024",
      "Schedules parallel chunks as a group\nTimes map–reduce per document",
      "Fixed engine and ordered merges\nTime for a complete Spark job",
    ],
    [
      "Dündar et al.\nIEEE UBMK 2025",
      "Compares chunking methods on GovReport\nConcatenates partial summaries",
      "Varies the nonoverlapping chunk limit\nMeasures chunk and merge work",
    ],
    [
      "Multi-Bin Batching\nACM TOMPECS 2026",
      "Groups by predicted output length\nCompares with FIFO and continuous batching",
      "Keeps request order fixed\nMeasures batch fill and inactive slots",
    ],
    [
      "Mind the Memory Gap\nIEEE CLOUD 2025",
      "Profiles decode in large GPU batches\nFinds memory-bandwidth saturation",
      "Measures job time and reserved memory\nHardware cause remains open",
    ],
  ];
  const table = slide.tables.add({ rows: values.length, columns: 3, left: 66, top: 205,
    width: 1148, height: 405, columnWidths: [230, 420, 498], values });
  table.borders.assign({ fill: style.table_grid_color, width: 1, style: "solid" });

  for (let row = 0; row < values.length; row++) {
    table.rows[row].height = row === 0 ? 45 : 90;
    for (let column = 0; column < 3; column++) {
      const cell = table.getCell(row, column);
      cell.fill = row === 0 ? style.table_heading_fill : style.background_fill;
      cell.text.style = { typeface: style.font_family, fontSize: 22,
        color: style.text_color, bold: row === 0, alignment: "left",
        verticalAlignment: "middle", wrap: "square" };
    }
  }
  table.cells.block({ row: 0, column: 0, rowCount: values.length, columnCount: 3 })
    .assign({ margins: { left: 10, right: 8, top: 5, bottom: 5 } });
  text(slide, "Different workloads, hardware, and timing methods limit direct numerical comparisons.", 625,
    { size: 22, height: 46 });

  slide = body(1, "Conclusions for the Nebula experiment",
    "500 fixed reports and one GPU. Values are ordered 1.5B / 7B / 14B.");
  const conclusionRows = [
    ["Batching gains", `${valuesByModel("batchSpeedup", 2, "×")} paired speedup\nWidth 15 relative to each model's 2,048 × 1 baseline`],
    ["Near width 12", `${valuesByModel("plateauPercent", 2, "%")} less median time at width 15\nPeak reserved memory increases at width 15 in all three models`],
    ["Long scalar input", `${valuesByModel("scalarSpeedup", 2, "×")} paired speedup\n${valuesByModel("generatedReductionPercent", 1, "%")} less generated work`],
    ["Model response", "14B takes the longest at every matched shape.\nRelative output preservation is inconclusive across all three models."],
  ];
  conclusionRows.forEach(([label, explanation], index) => {
    text(slide, label, 205 + index * 95, { width: 260, size: 26, bold: true, height: 85 });
    text(slide, explanation, 205 + index * 95, { left: 360, width: 854, size: 25, height: 85 });
  });
  text(slide, "Contribution: matched application-level measurements and linked traces. Mechanism explanations remain descriptive.", 610,
    { size: 22, height: 65 });

  slide = body(2, "Sources for the Nebula comparison",
    "Papers on summarization, chunking, and GPU batching");
  REFERENCES.forEach((reference, index) => {
    text(slide, `${reference.citation}\n${reference.location}`, 195 + index * 103,
      { size: 23, height: 98, name: reference.key });
  });
  text(slide, "Each paper measures performance using its own workload and baseline.", 625,
    { size: 21, height: 45 });

  const titles = [NEBULA_RELATED_WORK_TITLE, "Conclusions for the Nebula experiment",
    "Sources for the Nebula comparison"];
  const additions = titles.map((title, index) => {
    const slide = { title, publication_group: GROUP,
      finding_ids: index < 2 ? ["E28", "E27"] : [], charts: [], diagrams: [] };

    if (index === 1) {
      return { ...slide, evidence_sources: [BENCHMARK_DATA, "docs/report/data/trace_analysis_data.json"] };
    }

    return { ...slide, evidence_sources: SOURCES,
      citation_keys: REFERENCES.map(reference => reference.key),
      external_sources: REFERENCES.map(({ key, url, location }) => ({ key, url, location })) };
  });
  const indices = [...Array(insertion).keys(), count, count + 1,
    ...Array.from({ length: count - insertion }, (_, index) => insertion + index), count + 2];
  const final = updated.toProto();
  final.slides = indices.map((index, number) => ({ ...final.slides[index], index: number }));
  updated = Presentation.load(final);
  const allEntries = [...entries, ...additions];
  const mainCount = entries.filter(item => item.section === "main").length + 2;
  manifest.slides = indices.map((index, number) => ({ ...allEntries[index], number: number + 1,
    section: number < mainCount ? "main" : "appendix" }));
  const oldNumbers = new Map(keep.map((item, index) => [item.slide.number, index]));
  manifest.diagrams = manifest.diagrams.map(item => ({ ...item,
    slide: indices.indexOf(oldNumbers.get(item.slide)) + 1 }));

  const labels = (await updated.inspect({ kind: "shape,textbox", maxChars: 2000000 }))
    .ndjson.split("\n").filter(Boolean).map(JSON.parse);
  for (const label of labels.filter(item => item.name === "slide-number")) {
    updated.resolve(label.id).text = label.slideIndex < mainCount
      ? String(label.slideIndex + 1) : `A${label.slideIndex - mainCount + 1}`;
  }
  const originalOrder = [...sourceOrder, 0, 0, 0];
  return { presentation: updated, manifest, order: indices.map(index => originalOrder[index]) };
}
