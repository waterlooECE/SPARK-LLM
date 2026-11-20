import fs from "node:fs/promises";
import path from "node:path";
import { createHash } from "node:crypto";

const GROUP = "nebula-related-work";
const SOURCES = [
  "research/experiment9-nebula/comparison.md",
  "research/experiment9-nebula/conclusions.md",
  "docs/report/references.bib",
  "docs/report/data/model_comparison_data.json",
  "docs/report/data/trace_analysis_data.json",
];
const REFERENCES = [
  {
    key: "lin2024parrot",
    citation: "Lin et al. Parrot: Efficient Serving of LLM-based Applications with Semantic Variable.",
    location: "OSDI 2024. Section 8.2, Figures 11 and 14.",
    url: "https://www.usenix.org/conference/osdi24/presentation/lin-chaofan",
  },
  {
    key: "fernandez2025energy",
    citation: "Fernandez et al. Energy Considerations of Large Language Model Inference and Efficiency Optimizations.",
    location: "ACL 2025. Sections 2 and 3, Appendix E.",
    url: "https://aclanthology.org/2025.acl-long.1563/",
  },
  {
    key: "zheng2026batchllm",
    citation: "Zheng et al. BatchLLM: Optimizing Large Batched LLM Inference with Global Prefix Sharing and Throughput-oriented Token Batching.",
    location: "MLSys 2026 Industry Track. Sections 4.1 to 4.3.2.",
    url: "https://proceedings.mlsys.org/paper_files/paper/2026/hash/5b7ae1758452854dee4e962207d38304-Abstract-Conference.html",
  },
  {
    key: "ifath2026multirequestv1",
    citation: "Ifath and Haque. Characterizing Performance-Energy Trade-offs of Large Language Models in Multi-Request Workflows.",
    location: "Full arXiv:2604.09611v1, 2026. Sections 4 and 5, Figure 5.",
    url: "https://arxiv.org/abs/2604.09611v1",
  },
];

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

  const range = rows => {
    const values = rows.map(row => row.paired_speedup);
    return `${Math.min(...values).toFixed(3)}–${Math.max(...values).toFixed(3)}×`;
  };
  return {
    batchRange: range(width15),
    scalarRange: range(longest),
    plateauPercent: 100 * (1 - median(width15.map(row => row.complete_job_seconds))
      / median(width12.map(row => row.complete_job_seconds))),
    generatedReductionPercent: 100 * (1 - longest[0].generated_tokens / baseline[0].generated_tokens),
    width15Seconds: median(width15.map(row => row.complete_job_seconds)),
  };
}

export async function addNebulaRelatedWork({ presentation, manifest, order, root,
  Presentation, style }) {
  const payload = JSON.parse(await fs.readFile(path.join(root, SOURCES[3]), "utf8"));

  for (const [name, expected] of Object.entries(payload.source_sha256)) {
    const bytes = await fs.readFile(path.join(root, name));
    if (createHash("sha256").update(bytes).digest("hex") !== expected) {
      throw new Error(`Related-work publication source changed: ${name}`);
    }
  }

  const report = JSON.parse(await fs.readFile(
    path.join(root, "evidence/nebula-model-comparison/comparison.json"), "utf8"));
  if (report.state !== "comparison_ready" || report.accepted_timings !== 66) {
    throw new Error("The related-work slides require both completed Nebula cohorts");
  }
  const small = modelSummary(report.runs, "1.5B");
  const large = modelSummary(report.runs, "7B");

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
    + "Scope: completed 1.5B/7B cohorts only, same 500 ordered reports and one physical GPU. "
    + "Each speedup uses its own model's same-repetition 2048x1 baseline. All 66 accepted timings remain in the evidence inventory. "
    + "Complete-job time includes preparation, initialization/warmup, execution, output writing and acceptance/trace checks; queue wait, offline ROUGE and transfer are excluded. "
    + "The four papers have different workloads, engines, hardware, baselines and clocks. No cross-system speedup ranking is supported. "
    + "Parrot's published map-reduce evaluation favors Parrot over its vLLM baseline, while the inspected Ifath/Haque version favors vLLM over Parrot in a different setup. "
    + "Energy plots are not numerical runtime effects. BatchLLM's full-engine heavy-tail ratio is distinct from its token-batching ablation; Table 1/4 units and Table 2/4 GPU details retain their extraction limits. "
    + "Ifath/Haque is the full arXiv v1; Listing 1 and Section 4.3 give ambiguous throughput clocks. It is not asserted identical to the ACM article or conference abstract. "
    + "Application source chunks differ from engine prefill chunks. Same source volume and output allowance do not fix generated work or merge topology. "
    + "Trace associations do not isolate causes, logical inactive slots do not measure physical GPU idle time, and generation-time shares are not critical-path fractions. "
    + "ROUGE remains supporting output context and both original output-preservation verdicts remain inconclusive. This comparison adds no distributed-scaling result.";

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

  let slide = body(0, "GPU batching in related experiments",
    "Four selected works compared with the completed Nebula 1.5B and 7B study");
  const values = [
    ["Work", "Published experiment", "Experiment 9 difference"],
    ["Parrot\nOSDI 2024", "10 long documents\nA100 and LLaMA 13B\nMap-reduce latency",
      "500 GovReport reports\nFixed Transformers width sweep\nScalar recursive merges"],
    ["Energy\nConsiderations\nACL 2025", "Controlled input/output lengths\nBF16, PyTorch and vLLM\nEnergy and feasible batches",
      "FP16 and natural EOS\nComplete-job time and work\nEnergy remains unmeasured"],
    ["BatchLLM\nMLSys 2026\nIndustry Track", "Offline prefix sharing\nRequest reordering\nContinuous token batching",
      "FIFO and fixed membership\nObserved fill and inactive slots\nNo matched engine substitution"],
    ["Multi-Request\nWorkflows\narXiv v1, 2026", "10 long documents\nA100 and Llama-2-7B\nChain workflow latency",
      "Parallel maps and scalar merges\nObserved width plateau\nThree timings per condition"],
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
  text(slide, "Different baselines, hardware and timing clocks prevent a cross-system speedup ranking.", 625,
    { size: 22, height: 46 });

  slide = body(1, "Conclusions for the Nebula experiment",
    "500 fixed reports, one GPU and three timings. Values show 1.5B / 7B in that order");
  const conclusionRows = [
    ["Batching gains", `${small.batchRange} / ${large.batchRange}\nWidth 15 versus each model's 2,048 × 1 baseline`],
    ["Near width 12", `${small.plateauPercent.toFixed(3)}% / ${large.plateauPercent.toFixed(3)}% less median time at width 15\nHigher peak reserved memory at width 15`],
    ["Long scalar input", `${small.scalarRange} / ${large.scalarRange}\n${small.generatedReductionPercent.toFixed(1)}% / ${large.generatedReductionPercent.toFixed(1)}% less generated work and fewer merges`],
    ["Model response", `7B takes ${(large.width15Seconds / small.width15Seconds).toFixed(3)} times the 1.5B median at width 15\nIts larger relative gain coexists with higher time and memory`],
  ];
  conclusionRows.forEach(([label, explanation], index) => {
    text(slide, label, 205 + index * 95, { width: 260, size: 26, bold: true, height: 85 });
    text(slide, explanation, 205 + index * 95, { left: 360, width: 854, size: 25, height: 85 });
  });
  text(slide, "Contribution: matched application-level measurements and linked traces. Mechanism explanations remain descriptive.", 610,
    { size: 22, height: 65 });

  slide = body(2, "Sources for the Nebula comparison",
    "Retained versions and experimental locations");
  REFERENCES.forEach((reference, index) => {
    text(slide, `${reference.citation}\n${reference.location}`, 195 + index * 103,
      { size: 23, height: 98, name: reference.key });
  });
  text(slide, "Ifath/Haque: full arXiv v1, kept separate from the published ACM article.", 625,
    { size: 21, height: 45 });

  const titles = ["GPU batching in related experiments", "Conclusions for the Nebula experiment",
    "Sources for the Nebula comparison"];
  const additions = titles.map((title, index) => ({ title, publication_group: GROUP,
    finding_ids: index < 2 ? ["E26", "E27"] : [], charts: [], diagrams: [],
    evidence_sources: SOURCES, citation_keys: REFERENCES.map(reference => reference.key),
    external_sources: REFERENCES.map(reference => ({ key: reference.key, url: reference.url,
      location: reference.location })) }));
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
