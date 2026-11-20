"""Build the report from saved source and optional complete benchmark exports."""

import argparse
import json
import os
from pathlib import Path
import re
import shutil
import sys
import subprocess


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from spark_llm_summarization.report_data import (
    OBSERVATIONS,
    STUDY_RESULTS,
    checked_observations,
    checked_study_results,
    sha256,
)


ROOT = Path(__file__).resolve().parents[1]
EXECUTION_EXPORT = "evidence/execution-policy/export"
REPORT_NAMES = ("report", "report-human")
SOURCE_FILES = (
    "docs/report/how-to.md",
    OBSERVATIONS,
    STUDY_RESULTS,
    "docs/report/references.bib",
    "scripts/build_report.py",
    "scripts/render_report_figures.py",
    "src/spark_llm_summarization/reporting.py",
    "src/spark_llm_summarization/report_data.py",
    "src/spark_llm_summarization/report_figures.py",
    "src/spark_llm_summarization/experiments/chart_style.py",
    "src/spark_llm_summarization/experiments/study_diagnostics.py",
)


def checked_export(directory):
    """Verify exporter provenance before copying any result into the report."""
    directory = Path(directory).resolve()
    provenance = json.loads((directory / "provenance.json").read_text())

    if (
        not isinstance(provenance, dict)
        or provenance.get("format_version") != 1
        or provenance.get("purpose") != "benchmark"
        or provenance.get("complete") is not True
    ):
        raise ValueError("Report inputs must be complete benchmark exports")

    files = provenance.get("output_files", {})

    if (
        not isinstance(files, dict)
        or not {"campaign-summary.json", "tables/conditions.tex"} <= files.keys()
    ):
        raise ValueError("Export is missing its summary or conditions table")

    for name, expected in files.items():
        path = directory / name

        if (
            Path(name).is_absolute()
            or ".." in Path(name).parts
            or not path.resolve().is_relative_to(directory)
            or not path.is_file()
            or path.is_symlink()
            or sha256(path) != expected
        ):
            raise ValueError(f"Export file is missing, changed or unsafe: {name}")

    summary = json.loads((directory / "campaign-summary.json").read_text())

    if (
        not isinstance(summary, dict)
        or not re.fullmatch(r"[a-f0-9]{20}", provenance.get("campaign_id", ""))
        or summary.get("campaign_id") != provenance["campaign_id"]
        or summary.get("purpose") != "benchmark"
        or summary.get("complete") is not True
        or not summary.get("runs")
        or not isinstance(summary["runs"], list)
        or any(
            not isinstance(run, dict) or run.get("state") != "success"
            for run in summary["runs"]
        )
    ):
        raise ValueError(
            "Export summary does not describe a complete matching benchmark"
        )

    return provenance


def prepare_report(output, exports, *, report_name="report"):
    """Snapshot report inputs without changing their source or attached exports.

    Copy the bibliography beside the report because BibTeX resolves its relative
    path from the compiler output directory.
    """
    sys.path.insert(0, str(ROOT / "src"))
    from spark_llm_summarization.reporting import (
        write_execution_policy_tables,
        write_observation_tables,
        write_study_tables,
    )
    from spark_llm_summarization.report_figures import (
        FIGURE_DIRECTORY,
        checked_report_figures,
    )

    if report_name not in REPORT_NAMES:
        raise ValueError(f"Unknown report name: {report_name}")

    output = Path(output).resolve()
    checked = {}
    observations = checked_observations(ROOT / OBSERVATIONS)
    study = checked_study_results(ROOT / STUDY_RESULTS)
    figures = checked_report_figures(ROOT)

    for label, directory in [("execution-policy", ROOT / EXECUTION_EXPORT), *exports]:
        if not re.fullmatch(r"[a-z][a-z0-9-]{0,39}", label) or label in checked:
            raise ValueError("Export labels must be unique short lowercase names")

        directory = Path(directory).resolve()

        if output.is_relative_to(directory):
            raise ValueError("Report output must be outside the input export")

        checked[label] = (directory, checked_export(directory))

    output.mkdir(parents=True, exist_ok=False)
    source = output / "source"

    for name in (f"docs/report/{report_name}.tex", *SOURCE_FILES):
        target = source / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / name, target)

    for name, expected in figures["output_files"].items():
        target = source / "docs/report" / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / "docs/report" / name, target)

        if sha256(target) != expected:
            raise ValueError(f"Publication asset changed while copying: {name}")

    shutil.copyfile(
        ROOT / FIGURE_DIRECTORY / "provenance.json",
        source / FIGURE_DIRECTORY / "provenance.json",
    )
    write_observation_tables(source, observations)
    write_study_tables(source, study)
    generated = source / "docs/report/generated"
    paragraphs = []

    for label, (directory, provenance) in checked.items():
        selected = [
            name
            for name in provenance["output_files"]
            if Path(name).parts[0] in {"tables", "figures"}
            or name in {"campaign-summary.json", "plot-data.json"}
        ]
        for name in selected:
            target = generated / label / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(directory / name, target)

            if sha256(target) != provenance["output_files"][name]:
                raise ValueError(f"Export changed while copying: {label}/{name}")

        (generated / label / "provenance.json").write_text(
            json.dumps(provenance, indent=2) + "\n"
        )
        if label == "execution-policy":
            summary = json.loads((directory / "campaign-summary.json").read_text())
            write_execution_policy_tables(source, summary)

        paragraphs += [
            r"\subsection{Campaign " + label + "}",
            r"Campaign ID: \texttt{" + provenance["campaign_id"] + r"}.",
            r"\begin{center}",
            r"\resizebox{\linewidth}{!}{\input{generated/"
            + label
            + r"/tables/conditions.tex}}",
            r"\end{center}",
        ]

    if paragraphs:
        (generated / "campaigns.tex").write_text("\n".join(paragraphs) + "\n")

    return source


def build_report(output, exports=(), *, report_name="report"):
    local_tex = ROOT / "results/report-toolchain/TinyTeX/bin/universal-darwin"

    if not shutil.which("latexmk") and (local_tex / "latexmk").is_file():
        os.environ["PATH"] = str(local_tex) + os.pathsep + os.environ["PATH"]

    if any(not shutil.which(name) for name in ("latexmk", "pdflatex", "bibtex")):
        raise ValueError(
            "Install TeX Live with latexmk, pdflatex and bibtex, and add its bin directory to PATH"
        )

    source = prepare_report(output, exports, report_name=report_name)
    output = source.parent
    env = os.environ.copy()
    env.update(
        LC_ALL="C",
        SOURCE_DATE_EPOCH=env.get("SOURCE_DATE_EPOCH", "0"),
        FORCE_SOURCE_DATE="1",
    )
    versions = {
        name: subprocess.run(
            [name, "--version"], check=True, capture_output=True, text=True, env=env
        ).stdout
        for name in ("latexmk", "pdflatex", "bibtex")
    }
    command = [
        "latexmk",
        "-pdf",
        "-no-shell-escape",
        "-file-line-error",
        "-halt-on-error",
        "-interaction=nonstopmode",
        "-outdir=../../../build",
        f"{report_name}.tex",
    ]

    with (output / "build.log").open("w") as log:
        completed = subprocess.run(
            command,
            cwd=source / "docs/report",
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
        )

    pdf = output / "build" / f"{report_name}.pdf"

    if completed.returncode != 0 or not pdf.is_file():
        raise ValueError(f"Report compilation failed; inspect {output / 'build.log'}")

    log_path = output / "build" / f"{report_name}.log"
    log = log_path.read_text(errors="replace")

    if re.search(
        r"undefined (?:references|citations)|(?:Citation|Reference) .+ undefined|Overfull \\[hv]box",
        log,
    ):
        raise ValueError(
            f"Report has unresolved references or overflowing content; inspect {log_path}"
        )

    manifest = dict(
        format_version=1,
        command=command,
        tool_versions=versions,
        source_date_epoch=env["SOURCE_DATE_EPOCH"],
        locale=env["LC_ALL"],
        input_files={
            path.relative_to(source).as_posix(): sha256(path)
            for path in sorted(source.rglob("*"))
            if path.is_file()
        },
        pdf_sha256=sha256(pdf),
    )
    (output / "build-manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")

    return pdf


def build_preview(exports=(), *, report_name="report") -> Path:
    """Replace the local preview only after a successful isolated build."""
    if report_name not in REPORT_NAMES:
        raise ValueError(f"Unknown report name: {report_name}")

    preview = ROOT / "results" / f"{report_name}-preview"
    staged = ROOT / "results" / f"{report_name}-preview-build"

    for directory in (preview, staged):
        if directory.is_symlink() or (directory.exists() and not directory.is_dir()):
            raise ValueError("Each local report build path must be a regular directory")

    preview.parent.mkdir(parents=True, exist_ok=True)

    if staged.exists():
        shutil.rmtree(staged)

    build_report(staged, exports, report_name=report_name)

    if preview.exists():
        shutil.rmtree(preview)

    staged.rename(preview)

    return preview / "build" / f"{report_name}.pdf"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--report",
        choices=REPORT_NAMES,
        default="report",
        help="Report source to compile (default: report)",
    )
    destination = parser.add_mutually_exclusive_group(required=True)
    destination.add_argument(
        "--output",
        type=Path,
        help="New build directory outside input exports",
    )
    destination.add_argument(
        "--preview",
        action="store_true",
        help="Replace the selected report's local preview after success",
    )
    parser.add_argument(
        "--export",
        action="append",
        default=[],
        metavar="LABEL=DIRECTORY",
        help="Attach a checked complete benchmark export; repeat for additional campaigns",
    )
    args = parser.parse_args()
    exports = []

    for value in args.export:
        label, separator, directory = value.partition("=")

        if not separator or not directory:
            parser.error("--export requires LABEL=DIRECTORY")

        exports.append((label, Path(directory)))

    try:
        if args.preview:
            pdf = build_preview(exports, report_name=args.report)
        else:
            pdf = build_report(args.output, exports, report_name=args.report)

        print(pdf)
    except (
        ValueError,
        OSError,
        KeyError,
        TypeError,
        subprocess.CalledProcessError,
    ) as exc:
        parser.exit(1, f"Report build stopped: {exc}\n")


if __name__ == "__main__":
    main()
