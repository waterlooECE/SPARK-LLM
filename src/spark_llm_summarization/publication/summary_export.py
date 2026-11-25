"""Export the compact evidence and assets used by the publication."""

from pathlib import Path
import shutil
import tempfile

from ..artifacts import file_sha256, json_bytes, read_json
from ..report_figures import FIGURE_INPUTS, render_report_figures


# These validators also check the small receipts listed in their manifests.
RECEIPT_MANIFESTS = {
    "af-natural": (("retained_files", ""),),
    "chunk-size-benchmark": (("retained_files", ""), ("original_members", "original")),
    "input-shape-benchmark": (("files", ""), ("original_members", "original")),
    "input-volume-calibration": (("files", ""), ("original_members", "original")),
    "large-scalar-calibration": (("files", ""), ("original_members", "original")),
    "large-scalar-capacity": (("files", ""),),
}
REVIEW_FILES = (
    "docs/findings.md",
    "docs/experiment-runs.md",
    "docs/report/evidence-map.md",
    "docs/report/data/claim_sources.json",
    "docs/report/data/run_register.csv",
    "docs/presentation/data/chart-data.json",
    "docs/presentation/data/evidence-register.json",
    "docs/presentation/data/slide-manifest.json",
    "evidence/publication-inputs/README.md",
    "evidence/nebula-streaming-baseline/reference.json",
)
STREAMING_OUTCOME = (
    "results/analysis/nebula-document-streaming-20261123T015500843585Z/"
    "verified-outcome.json"
)
COMPACT_SUFFIXES = {
    ".csv",
    ".json",
    ".jsonl",
    ".md",
    ".pdf",
    ".png",
    ".py",
    ".sha256",
    ".svg",
    ".toml",
}
RAW_FILENAMES = {"corpus.json", "summaries.json", "trace.json", "events.json"}
README = """# Experiment summaries

Use `assets/figures/` for the rendered PDF, SVG and PNG figures, `assets/tables/`
for tables, and `assets/data/` for plot values. The editable slide chart data
and evidence register are in `inputs/docs/presentation/data/`.

`inputs/docs/report/evidence-map.md` and `inputs/docs/findings.md` explain what
the measurements support. The inputs retain individual run timings, saved
quality results and the compact receipts used to verify them. The figure
builder ran on this input snapshot. `manifest.json` records the file hashes
and lists any optional local follow-up missing from this export.

The saved measurements support figure reproduction and review. Fresh trace
validation and summary rescoring require the original results.
"""


def _input_paths(root: Path) -> set[Path]:
    paths = {Path(name) for name in (*FIGURE_INPUTS, *REVIEW_FILES)}
    for cohort, fields in RECEIPT_MANIFESTS.items():
        directory = Path("evidence") / cohort
        manifest = read_json(root / directory / "manifest.json")
        for field, prefix in fields:
            paths.update(directory / prefix / member for member in manifest[field])

    return paths


def _copy_input(root: Path, destination: Path, relative: Path) -> None:
    if (
        relative.is_absolute()
        or ".." in relative.parts
        or relative.suffix not in COMPACT_SUFFIXES
        or relative.name in RAW_FILENAMES
        or (relative.suffix == ".jsonl" and relative.name != "document-scores.jsonl")
    ):
        raise ValueError(f"Unexpected file in compact export inputs: {relative}")

    source = root / relative
    if source.resolve() != source or not source.is_file():
        raise ValueError(f"Missing or linked compact input: {relative}")

    checksum = file_sha256(source)
    target = destination / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, target)
    if file_sha256(target) != checksum:
        raise ValueError(f"Compact input changed while copying: {relative}")


def export_experiment_summaries(root: Path, output: Path) -> dict:
    """Keep a checked input snapshot and render its publication assets offline."""
    root = root.resolve()
    output = root / output
    if output.exists() or output.is_symlink():
        raise FileExistsError(f"Export output must be a new directory: {output}")

    output = output.resolve()
    results = root / "results"
    if output == results or not output.is_relative_to(results):
        raise ValueError("Write the experiment summary export under results/")

    paths = _input_paths(root)
    streaming = Path(STREAMING_OUTCOME)
    missing = []
    if (root / streaming).is_file():
        paths.add(streaming)
    else:
        missing.append(streaming.as_posix())

    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".summaries-", dir=output.parent) as tmp:
        staged = Path(tmp) / "export"
        snapshot = staged / "inputs"
        for relative in sorted(paths):
            _copy_input(root, snapshot, relative)

        rendered = render_report_figures(snapshot, staged / "assets")
        (staged / "README.md").write_text(README)
        manifest = dict(
            format_version=1,
            purpose="experiment_summary_export",
            input_count=len(paths),
            rendered_asset_count=len(rendered["output_files"]),
            missing_optional_inputs=missing,
            files={
                path.relative_to(staged).as_posix(): dict(
                    sha256=file_sha256(path), size_bytes=path.stat().st_size
                )
                for path in sorted(staged.rglob("*"))
                if path.is_file()
            },
        )
        (staged / "manifest.json").write_bytes(json_bytes(manifest))

        if output.exists() or output.is_symlink():
            raise FileExistsError(f"Export output appeared during rendering: {output}")
        staged.rename(output)

    return manifest
