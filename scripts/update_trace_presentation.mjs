import fs from "node:fs/promises";
import path from "node:path";
import { createHash } from "node:crypto";
import { execFileSync } from "node:child_process";
import { fileURLToPath, pathToFileURL } from "node:url";
import { addTraceAnalysis } from "./nebula_trace_presentation.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const source = path.join(root, "docs/presentation/presentation.pptx");
const manifestPath = path.join(root, "docs/presentation/data/slide-manifest.json");
const digest = bytes => createHash("sha256").update(bytes).digest("hex");

async function main() {
  const modules = process.env.RUNTIME_NODE_MODULES;
  const python = process.env.RUNTIME_PYTHON;
  const skill = process.env.PRESENTATIONS_SKILL_DIR;
  if (!modules || !python || !skill) {
    throw new Error("Configure the presentation runtime in docs/presentation/README.md");
  }
  const build = path.resolve(process.argv[2] ?? path.join(root, "results/presentation-build", `traces-${Date.now()}`));
  await fs.mkdir(build, { recursive: false });
  await fs.mkdir(path.join(build, "output"));
  await fs.mkdir(path.join(build, "renders"));
  const { Presentation, PresentationFile, FileBlob } = await import(pathToFileURL(
    path.join(modules, "@oai/artifact-tool/dist/artifact_tool.mjs")));
  const { finalizePresentation, applyPresentationChartFont } = await import(pathToFileURL(
    path.join(skill, "container_tools/artifact_tool_utils.mjs")));
  const originalBytes = await fs.readFile(source);
  const originalManifest = await fs.readFile(manifestPath);
  const imported = await PresentationFile.importPptx(await FileBlob.load(source));
  const style = JSON.parse(await fs.readFile(path.join(root, "docs/presentation/data/style.json"), "utf8"));
  const updated = await addTraceAnalysis({ presentation: imported,
    manifest: JSON.parse(originalManifest),
    order: imported.slides.items.map((_, index) => index + 1), root,
    Presentation, applyPresentationChartFont, style });
  const presentation = updated.presentation;
  await fs.writeFile(path.join(build, "original.pptx"), originalBytes);
  await fs.writeFile(path.join(build, "order.json"), JSON.stringify(updated.order));
  const candidate = path.join(build, "candidate.pptx");
  await (await PresentationFile.exportPptx(presentation)).save(candidate);
  const native = path.join(build, "native.pptx");
  execFileSync(python, [path.join(root, "scripts/preserve_chart_sources.py"),
    "--source", source, "--candidate", candidate, "--output", native,
    "--order", path.join(build, "order.json")], { stdio: "inherit" });

  const chartOwners = [], tableOwners = [];
  presentation.slides.items.forEach((slide, index) => {
    if (slide.charts.items.length) chartOwners.push(index + 1);
    if (slide.tables.items.length) tableOwners.push(index + 1);
  });
  const final = path.join(build, "output/presentation.pptx");
  await finalizePresentation({ workspaceDir: build, candidatePath: native, finalPath: final,
    explicitTotalSlideCount: presentation.slides.items.length, pythonExecutable: python,
    materializeLiteralChartWorkbooks: true, nativeChartTargetApplication: "portable",
    integrityValidatorPath: path.join(skill, "container_tools/inspect_presentation_package_integrity.py"),
    layoutValidatorPath: path.join(skill, "container_tools/inspect_presentation_layout_geometry.py"),
    layoutArgs: ["--expected-slide-size-emu", "12192000,6858000", "--validate-heading-fit",
      ...tableOwners.flatMap(number => ["--require-native-table-slide", String(number)])],
    requiredNativeTableOwnerSlides: tableOwners, requiredNativeChartOwnerSlides: chartOwners,
    requiredEmbeddedWorkbookChartOwnerSlides: chartOwners.filter(number => updated.order[number - 1] !== 0),
    fontPolicy: { basis: "reference", families: [style.font_family], referencePath: source,
      referenceSha256: digest(originalBytes) }, verifyArtifactToolImport: true,
    receiptPath: path.join(build, "validation.json") });
  const completed = await PresentationFile.importPptx(await FileBlob.load(final));
  for (const [index, slide] of completed.slides.items.entries()) {
    const image = await completed.export({ slide, format: "png", scale: 1 });
    await fs.writeFile(path.join(build, "renders", `slide-${String(index + 1).padStart(2, "0")}.png`),
      new Uint8Array(await image.arrayBuffer()));
  }
  await fs.writeFile(path.join(build, "inspection.ndjson"),
    (await completed.inspect({ kind: "shape,textbox,chart,table", maxChars: 2000000 })).ndjson);
  if (digest(await fs.readFile(source)) !== digest(originalBytes)
      || digest(await fs.readFile(manifestPath)) !== digest(originalManifest)) {
    throw new Error("The maintained presentation changed during the update");
  }
  await fs.copyFile(final, source);
  await fs.writeFile(manifestPath, JSON.stringify(updated.manifest, null, 2) + "\n");
  execFileSync(path.join(root, ".venv/bin/python"),
    [path.join(root, "scripts/check_publication.py"), "--write-register"], { stdio: "inherit" });
  console.log(JSON.stringify({ output: source, build, slides: completed.slides.items.length }));
}

await main().catch(error => { console.error(error.stack); process.exitCode = 1; });
