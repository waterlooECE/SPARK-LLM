"""Build the report from saved source and optional complete benchmark exports."""

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import subprocess


ROOT = Path(__file__).resolve().parents[1]
OBSERVATIONS = "docs/report/data/length-scaling-r1.json"
SOURCE_FILES = (
    "docs/report/report.tex",
    "docs/report/results.tex",
    "docs/report/how-to.md",
    OBSERVATIONS,
    "docs/proposal/references.bib",
    "scripts/build_report.py",
)


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def checked_observations(path):
    """Check the complete first-repetition record used by the report tables."""
    data = json.loads(Path(path).read_text())
    rows = data.get("observations", [])
    expected = {
        (profile, policy, workers)
        for profile in ("low", "moderate", "high")
        for policy in ("equal_count", "token_balanced")
        for workers in (1, 2, 3)
    }
    digest = hashlib.sha256(
        json.dumps(rows, sort_keys=True, allow_nan=False).encode()
    ).hexdigest()

    if (
        data.get("format_version") != 1
        or data.get("kind") != "completed_repetition"
        or data.get("purpose") != "benchmark"
        or data.get("stage") != "length-scaling"
        or data.get("repetition") != 1
        or data.get("planned_repetitions") != 3
        or data.get("source_campaign_complete") is not False
        or data.get("observations_per_condition") != 1
        or not re.fullmatch(r"[a-f0-9]{20}", data.get("campaign_id", ""))
        or digest != data.get("records_sha256")
        or len(rows) != len(expected)
        or len({row["run_id"] for row in rows}) != len(expected)
        or {(r["profile"], r["policy"], r["gpu_workers"]) for r in rows} != expected
        or not all(
            data.get("validation", {}).get(key) is True
            for key in (
                "raw_metrics_and_rouge_revalidated",
                "regenerated_summary_byte_identical",
                "exact_chunk_and_merge_counts",
            )
        )
    ):
        raise ValueError("Invalid or altered first-repetition observations")

    controls = data["controls"]

    if any(
        controls.get(key) != value
        for key, value in {
            "partitions": 12,
            "chunk_source_tokens": 2048,
            "chunk_width": 1,
            "max_new_tokens": 256,
            "weight_format": "fp16",
        }.items()
    ) or not all(
        re.fullmatch(r"[a-f0-9]{64}", data.get("provenance", {}).get(key, ""))
        for key in (
            "evidence_bundle_sha256",
            "audit_validation_sha256",
            "source_csv_sha256",
            "analysis_provenance_sha256",
        )
    ):
        raise ValueError("Observation controls or source checksums are incompatible")

    for row in rows:
        duration = row["complete_job_seconds"]

        if (
            not row["run_id"].startswith("r001-")
            or type(duration) not in (int, float)
            or not math.isfinite(duration)
            or duration <= 0
            or type(row["gpu_workers"]) is not int
            or row["document_count"] != controls["documents_per_run"]
            or row["source_tokens"] != controls["source_tokens_per_run"]
            or row["spark_failed_tasks"] != 0
            or row["spark_retried_tasks"] != 0
            or not 0 <= row["rouge_l_f1"] <= 1
            or not math.isclose(
                row["documents_per_second"],
                row["document_count"] / duration,
                rel_tol=1e-12,
            )
            or not math.isclose(
                row["source_tokens_per_second"],
                row["source_tokens"] / duration,
                rel_tol=1e-12,
            )
            or not math.isclose(
                row["documents_per_allocated_gpu_hour"],
                3600 * row["document_count"] / (row["gpu_workers"] * duration),
                rel_tol=1e-12,
            )
        ):
            raise ValueError(
                "Observation counts or throughput differ from the recorded work"
            )

    for profile in ("low", "moderate", "high"):
        selected = [row for row in rows if row["profile"] == profile]

        if any(
            not re.fullmatch(r"[a-f0-9]{64}", row["summary_set_sha256"])
            for row in selected
        ):
            raise ValueError("Observation output checksums are missing")

        for key in ("summary_set_sha256", "generated_tokens", "rouge_l_f1"):
            if len({row[key] for row in selected}) != 1:
                raise ValueError(
                    "The reported within-workload output equality does not hold"
                )

    return data


def write_observation_tables(source, data):
    """Derive report tables and prose values from the same checked observations."""
    output = source / "docs/report/generated/observations"
    output.mkdir(parents=True)
    rows = {
        (r["profile"], r["policy"], r["gpu_workers"]): r for r in data["observations"]
    }
    profiles = ("low", "moderate", "high")

    def table(name, headers, values, layout, caption):
        lines = [
            r"\begin{table}[htbp]",
            r"\centering",
            r"\small",
            r"\begin{tabular}{" + layout + "}",
            r"\hline",
            " & ".join(headers) + r" \\",
            r"\hline",
        ]
        lines += [" & ".join(map(str, row)) + r" \\" for row in values]
        lines += [
            r"\hline",
            r"\end{tabular}",
            r"\caption{" + caption + "}",
            r"\label{tab:" + name + "}",
            r"\end{table}",
        ]
        (output / (name + ".tex")).write_text("\n".join(lines) + "\n")

    times, scaling, quality = [], [], []
    time_reductions = {}
    three_gpu_speedups = []

    for profile in profiles:
        for workers in (1, 2, 3):
            equal_count = rows[profile, "equal_count", workers]
            balanced = rows[profile, "token_balanced", workers]
            equal_seconds = equal_count["complete_job_seconds"]
            balanced_seconds = balanced["complete_job_seconds"]
            reduction = 100 * (equal_seconds - balanced_seconds) / equal_seconds
            time_reductions[profile, workers] = reduction
            times.append(
                (
                    profile.capitalize(),
                    workers,
                    f"{equal_seconds:.1f}",
                    f"{balanced_seconds:.1f}",
                    f"{reduction:+.1f}",
                )
            )

        equal_count = rows[profile, "equal_count", 3]
        balanced = rows[profile, "token_balanced", 3]
        equal_speedup = (
            rows[profile, "equal_count", 1]["complete_job_seconds"]
            / equal_count["complete_job_seconds"]
        )
        balanced_speedup = (
            rows[profile, "token_balanced", 1]["complete_job_seconds"]
            / balanced["complete_job_seconds"]
        )
        three_gpu_speedups.extend((equal_speedup, balanced_speedup))
        scaling.append(
            (
                profile.capitalize(),
                f"{equal_count['documents_per_second']:.4f}",
                f"{balanced['documents_per_second']:.4f}",
                f"{equal_speedup:.2f}",
                f"{balanced_speedup:.2f}",
            )
        )
        quality.append(
            (
                profile.capitalize(),
                equal_count["chunk_calls"],
                equal_count["merge_calls"],
                f"{equal_count['rouge_l_f1']:.5f}",
            )
        )

    table(
        "observed-runtime",
        ("Workload", "GPUs", "A time (s)", "B time (s)", r"Reduction (\%)"),
        times,
        "lrrrr",
        "Complete-job time in repetition 1. A is equal-count placement; B is source-token balancing. Positive reduction means B is faster. Each condition has one observation.",
    )
    table(
        "observed-scaling",
        ("Workload", "A reports/s", "B reports/s", "$S_A(3)$", "$S_B(3)$"),
        scaling,
        "lrrrr",
        "Three-GPU throughput and speedup in repetition 1. Speedup uses each policy's own one-GPU measurement.",
    )
    table(
        "observed-quality",
        ("Workload", "Chunk calls", "Merge calls", "ROUGE-L F1"),
        quality,
        "lrrr",
        "Logical call counts and document-macro ROUGE-L F1. Each workload has identical outputs across its six settings in repetition 1.",
    )
    high_equal_count = rows["high", "equal_count", 3]
    high_balanced = rows["high", "token_balanced", 3]
    values = dict(
        ObservedConditions=len(rows),
        ObservedDocuments=data["controls"]["documents_per_run"],
        ObservedDocumentExecutions=sum(
            row["document_count"] for row in data["observations"]
        ),
        HighTimeA=f"{high_equal_count['complete_job_seconds']:.1f}",
        HighTimeB=f"{high_balanced['complete_job_seconds']:.1f}",
        HighReduction=f"{time_reductions['high', 3]:.1f}",
        HighRateA=f"{high_equal_count['documents_per_second']:.4f}",
        HighRateB=f"{high_balanced['documents_per_second']:.4f}",
        LowReduction=f"{time_reductions['low', 3]:.1f}",
        MinimumSpeedup=f"{min(three_gpu_speedups):.2f}",
        MaximumSpeedup=f"{max(three_gpu_speedups):.2f}",
    )
    (output / "values.tex").write_text(
        "\n".join(
            rf"\newcommand{{\{name}}}{{{value}}}" for name, value in values.items()
        )
        + "\n"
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


def prepare_report(output, exports):
    """Snapshot report inputs without changing their source or attached exports.

    Copy the bibliography beside the report because BibTeX resolves its relative
    path from the compiler output directory.
    """
    output = Path(output).resolve()
    checked = {}
    observations = checked_observations(ROOT / OBSERVATIONS)

    for label, directory in exports:
        if not re.fullmatch(r"[a-z][a-z0-9-]{0,39}", label) or label in checked:
            raise ValueError("Export labels must be unique short lowercase names")

        directory = Path(directory).resolve()

        if output.is_relative_to(directory):
            raise ValueError("Report output must be outside the input export")

        checked[label] = (directory, checked_export(directory))

    output.mkdir(parents=True, exist_ok=False)
    source = output / "source"

    for name in SOURCE_FILES:
        target = source / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / name, target)

    shutil.copyfile(
        ROOT / "docs/proposal/references.bib", source / "docs/report/references.bib"
    )
    write_observation_tables(source, observations)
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


def build_report(output, exports=()):
    if any(not shutil.which(name) for name in ("latexmk", "pdflatex", "bibtex")):
        raise ValueError(
            "Install TeX Live with latexmk, pdflatex and bibtex, and add its bin directory to PATH"
        )

    source = prepare_report(output, exports)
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
        "report.tex",
    ]

    with (output / "build.log").open("w") as log:
        completed = subprocess.run(
            command,
            cwd=source / "docs/report",
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
        )

    pdf = output / "build/report.pdf"

    if completed.returncode != 0 or not pdf.is_file():
        raise ValueError(f"Report compilation failed; inspect {output / 'build.log'}")

    log = (output / "build/report.log").read_text(errors="replace")

    if re.search(
        r"undefined (?:references|citations)|(?:Citation|Reference) .+ undefined|Overfull \\[hv]box",
        log,
    ):
        raise ValueError(
            f"Report has unresolved references or overflowing content; inspect {output / 'build/report.log'}"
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        type=Path,
        required=True,
        help="New build directory outside input exports",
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
        print(build_report(args.output, exports))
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
