"""Validate and regenerate publication assets from retained experiment evidence."""

import hashlib
import json
from pathlib import Path

from .publication.inputs import INPUT_FILES
from .publication.af_evidence import INPUT_FILES as AF_INPUT_FILES
from .publication.nebula import INPUT_FILES as NEBULA_INPUT_FILES
from .publication.nebula_1024 import INPUT_FILES as NEBULA_1024_INPUT_FILES
from .publication.model_comparison import INPUT_FILES as MODEL_COMPARISON_INPUT_FILES
from .publication.trace_analysis import INPUT_FILES as TRACE_ANALYSIS_INPUT_FILES

FIGURE_DIRECTORY = "docs/report/figures"
FIGURE_NAMES = (
    "af-placement",
    "af-throughput",
    "af-quality",
    "af-tails",
    "all-run-variation",
    "architecture",
    "batch-widths",
    "batching-effects",
    "batching-quality",
    "batching-runtime",
    "chunk-size-batching",
    "input-calibration",
    "input-shape-comparison",
    "estimated-compute",
    "native-task-timelines",
    "nebula-input-shape",
    "nebula-input-shape-1024",
    "nebula-1024-speedup-stopping",
    "nebula-1024-occupancy",
    "model-comparison-performance",
    "model-comparison-work-memory",
    "model-comparison-output",
    "trace-source-length",
    "trace-batching",
    "partition-loads",
    "policy-effects",
    "quality-distributions",
    "source-lengths",
    "strong-scaling",
    "tails-and-granularity",
    "workload-scaling",
)
FIGURE_INPUTS = (
    *AF_INPUT_FILES,
    *NEBULA_INPUT_FILES,
    *NEBULA_1024_INPUT_FILES,
    *MODEL_COMPARISON_INPUT_FILES,
    *TRACE_ANALYSIS_INPUT_FILES,
    "evidence/input-shape-benchmark/analysis.json",
    "evidence/input-shape-benchmark/manifest.json",
    "evidence/input-volume-calibration/analysis.json",
    "evidence/input-volume-calibration/manifest.json",
    "evidence/large-scalar-calibration/analysis.json",
    "evidence/large-scalar-calibration/manifest.json",
    "evidence/large-scalar-capacity/manifest.json",
    "evidence/chunk-size-benchmark/analysis.json",
    "evidence/chunk-size-benchmark/manifest.json",
    "docs/report/data/completed-study.json",
    "evidence/full-study/study.json",
    "evidence/full-study/principal.tar.gz.sha256",
    "evidence/full-study/natural.tar.gz.sha256",
    "evidence/execution-policy/stage-diagnostics.json",
    "evidence/execution-policy/export/tables/execution-policy-pairs.csv",
    "evidence/workload-scaling/analysis.json",
    "evidence/workload-scaling/run-register.csv",
    "evidence/all-study-review/review.json",
    "evidence/estimated-compute/analysis.json",
    "evidence/estimated-compute/analysis-provenance.json",
    *INPUT_FILES,
    "src/spark_llm_summarization/experiments/output_budget_analysis.py",
    "src/spark_llm_summarization/artifacts.py",
    "scripts/render_report_figures.py",
    "src/spark_llm_summarization/report_figures.py",
    *(
        f"src/spark_llm_summarization/publication/{name}.py"
        for name in (
            "__init__",
            "inputs",
            "study",
            "system",
            "comparisons",
            "workload",
            "variation",
            "compute",
            "diagnostics",
            "chunk_sizes",
            "calibration",
            "input_shapes",
            "af",
            "af_evidence",
            "nebula",
            "nebula_1024",
            "nebula_quality",
            "model_comparison",
            "trace_analysis",
            "slides",
            "style",
        )
    ),
)


def _sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def checked_report_figures(root: Path, directory: Path | None = None) -> dict:
    """Reject stale sources or altered assets without importing plotting libraries."""
    directory = directory or root / FIGURE_DIRECTORY
    manifest = json.loads((directory / "provenance.json").read_text())
    required = {
        f"figures/{name}.{extension}"
        for name in FIGURE_NAMES
        for extension in ("pdf", "svg", "png")
    }
    outputs = manifest.get("output_files", {})

    if (
        manifest.get("format_version") != 2
        or manifest.get("purpose") != "publication_assets"
        or set(manifest.get("input_files", {})) != set(FIGURE_INPUTS)
        or not required <= outputs.keys()
    ):
        raise ValueError("Publication asset manifest has an incompatible scope")

    for name, expected in manifest["input_files"].items():
        path = root / name
        if not path.is_file() or _sha256(path) != expected:
            raise ValueError(f"Publication input changed; regenerate assets: {name}")

    report = directory.parent.resolve()
    for name, expected in outputs.items():
        path = report / name
        if (
            Path(name).is_absolute()
            or ".." in Path(name).parts
            or Path(name).parts[0] not in {"figures", "tables", "data"}
            or not path.resolve().is_relative_to(report)
            or path.is_symlink()
            or not path.is_file()
            or _sha256(path) != expected
        ):
            raise ValueError(f"Publication asset is missing, changed or unsafe: {name}")

    return manifest


def render_report_figures(root: Path, output: Path) -> dict:
    """Generate the paper assets and shared slide data in a new local directory."""
    import matplotlib

    from .publication.study import StudyAssets
    from .publication.system import SystemAssets
    from .publication.comparisons import ComparisonAssets
    from .publication.workload import WorkloadAssets
    from .publication.variation import VariationAssets
    from .publication.compute import ComputeAssets
    from .publication.diagnostics import DiagnosticAssets
    from .publication.chunk_sizes import ChunkSizeAssets
    from .publication.calibration import CalibrationAssets
    from .publication.input_shapes import InputShapeAssets
    from .publication.slides import SlideData
    from .publication.af import AFAssets
    from .publication.nebula import NebulaAssets
    from .publication.nebula_1024 import Nebula1024Assets
    from .publication.model_comparison import ModelComparisonAssets
    from .publication.trace_analysis import TraceAnalysisAssets
    from .publication.style import (
        REPETITION_COLORS,
        BATCH_COLORS,
        BRAND_COLORS,
        WORKLOAD_COLORS,
        POLICY_REPETITION_COLORS,
        POLICY_MEDIAN_COLORS,
        PALETTE_SOURCE,
    )

    output = output.resolve()
    if output.is_relative_to(root.resolve() / "evidence"):
        raise ValueError("Publication rendering must not overwrite retained evidence")

    inputs = {name: _sha256(root / name) for name in FIGURE_INPUTS}
    output.mkdir(parents=True, exist_ok=False)
    for name in ("figures", "tables", "data"):
        (output / name).mkdir()

    with matplotlib.rc_context({"svg.hashsalt": "llm-summarization-publication"}):
        for renderer in (
            StudyAssets,
            SystemAssets,
            ComparisonAssets,
            WorkloadAssets,
            VariationAssets,
            ComputeAssets,
            DiagnosticAssets,
            ChunkSizeAssets,
            CalibrationAssets,
            InputShapeAssets,
            AFAssets,
            NebulaAssets,
            Nebula1024Assets,
            ModelComparisonAssets,
            TraceAnalysisAssets,
            SlideData,
        ):
            renderer(root, output).render()

    (output / "data/style.json").write_text(
        json.dumps(
            dict(
                repetitions=REPETITION_COLORS,
                batch_widths=BATCH_COLORS,
                brand=BRAND_COLORS,
                workloads=WORKLOAD_COLORS,
                policy_repetitions=POLICY_REPETITION_COLORS,
                policy_medians=POLICY_MEDIAN_COLORS,
                source=PALETTE_SOURCE,
            ),
            indent=2,
        )
        + "\n"
    )
    if inputs != {name: _sha256(root / name) for name in FIGURE_INPUTS}:
        raise ValueError("Publication inputs changed during rendering")

    manifest = dict(
        format_version=2,
        purpose="publication_assets",
        input_files=inputs,
        output_files={
            path.relative_to(output).as_posix(): _sha256(path)
            for path in sorted(output.rglob("*"))
            if path.is_file()
        },
    )
    (output / "figures/provenance.json").write_text(
        json.dumps(manifest, indent=2) + "\n"
    )
    return checked_report_figures(root, output / "figures")
