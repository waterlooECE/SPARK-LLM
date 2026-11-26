"""Reproducible CSV/LaTeX tables and static figures outside retained campaigns."""

import csv
from importlib import metadata
import json
from pathlib import Path
import platform
import shutil
import tempfile

from spark_llm_summarization.artifacts import (
    file_sha256,
    json_bytes,
    read_json,
    save_source_snapshot,
    write_new,
)
from spark_llm_summarization.experiments.bundles import result_file_signatures
from spark_llm_summarization.experiments.export_data import (
    collect_export_data,
    PERFORMANCE,
    WORK_AWARE_METRICS,
)
from spark_llm_summarization.experiments.figures import PURPOSES, render_figures
from spark_llm_summarization.experiments.performance import METRIC_DEFINITIONS
from spark_llm_summarization.experiments.runner import campaign_lock


ROOT = Path(__file__).resolve().parents[3]


def _input_hashes(campaign):
    return {
        name: file_sha256(campaign / name)
        for name in result_file_signatures(campaign)
        if Path(name).parts[0] != "reports"
    }


def _write_csv(path, rows, *, scope, columns=()):
    records = [dict(**scope, **row) for row in rows]
    fields = list(
        dict.fromkeys(
            [*scope, *columns, *sorted({key for row in records for key in row})]
        )
    )

    with path.open("x", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        for row in records:
            writer.writerow(
                {
                    key: (
                        json.dumps(value, sort_keys=True, separators=(",", ":"))
                        if isinstance(value, (dict, list))
                        else value
                    )
                    for key, value in row.items()
                }
            )


def tex_escape(value):
    replacements = {
        "\\": r"\textbackslash{}",
        "&": r"\&",
        "%": r"\%",
        "$": r"\$",
        "#": r"\#",
        "_": r"\_",
        "{": r"\{",
        "}": r"\}",
        "~": r"\textasciitilde{}",
        "^": r"\textasciicircum{}",
    }

    return "".join(replacements.get(char, char) for char in str(value)).replace(
        "\n", " "
    )


def _number(value):
    return "NA" if value is None else f"{value:.4g}"


def _range(stats):
    if stats["n"] == 0:
        return "NA"

    return f"{_number(stats['median'])} [{_number(stats['minimum'])}, {_number(stats['maximum'])}]"


def _write_tex(path, title, headers, rows, layout):
    lines = [
        r"\begin{tabular}{" + layout + "}",
        r"\multicolumn{" + str(len(headers)) + "}{l}{" + tex_escape(title) + r"} \\",
        " & ".join(map(tex_escape, headers)) + r" \\",
        r"\hline",
    ]
    lines.extend(" & ".join(map(tex_escape, row)) + r" \\" for row in rows)
    lines += [r"\end{tabular}", ""]
    path.write_text("\n".join(lines), encoding="utf-8")


def _policy_pair_rows(report):
    """Keep every planned A/B repetition, including unavailable partners."""
    rows = []

    for group in report.get("policy_comparisons", []):
        context = {
            key: group[key]
            for key in (
                "pair_key", "manifest_sha256", "profile", "gpu_workers", "partitions"
            )
        }
        for pair in group["repetitions"]:
            rows.append(
                dict(
                    **context,
                    **pair,
                    available=True,
                    equal_count_state="success",
                    token_balanced_state="success",
                )
            )

        for pair in group["incomplete_repetitions"]:
            rows.append(dict(**context, **pair, available=False))

    return sorted(rows, key=lambda row: (row["pair_key"], row["repetition"]))


def write_tables(data, report, output):
    output.mkdir()
    scope = dict(campaign_id=data["campaign_id"], purpose=data["purpose"])
    condition_rows = []

    for condition in data["conditions"]:
        row = {key: value for key, value in condition.items() if key != "statistics"}
        for metric in PERFORMANCE:
            row.update(
                {
                    metric + "_" + stat: value
                    for stat, value in condition["statistics"][metric].items()
                }
            )

        condition_rows.append(row)

    _write_csv(
        output / "conditions.csv",
        condition_rows,
        scope=scope,
        columns=("condition_id",),
    )

    if "experiments" in report:
        runs = {run["run_id"]: run for run in report["runs"]}
        memberships = [
            dict(
                experiment_id=experiment["id"],
                experiment_number=experiment["number"],
                run_id=run_id,
                condition_id=runs[run_id]["condition_id"],
                repetition=runs[run_id]["repetition"],
                shared=run_id in experiment["shared_run_ids"],
            )
            for experiment in report["experiments"]
            for run_id in experiment["run_ids"]
        ]
        _write_csv(
            output / "experiment-runs.csv",
            memberships,
            scope=scope,
            columns=("experiment_number", "experiment_id", "run_id"),
        )

    for filename, rows, columns in (
        (
            "runs",
            data["runs"],
            ("run_id", "condition_id", "state", "repetition", *PERFORMANCE),
        ),
        ("attempts", report["attempts"], ("run_id", "attempt", "state")),
        ("workers", data["workers"], ("run_id", "condition_id", "host")),
        ("stages", data["stages"], ("run_id", "stage")),
        ("phases", data["phases"], ("run_id", "phase", "seconds")),
        (
            "chunk-batches",
            data["batches"],
            ("run_id", "actual_width", "physical_chunk_batches"),
        ),
        ("dependencies", data["dependencies"], ("run_id", "call_id")),
    ):
        _write_csv(output / (filename + ".csv"), rows, scope=scope, columns=columns)

    work_columns = (
        "run_id",
        "condition_id",
        "state",
        "repetition",
        "gpu_workers",
        "partitions",
        "chunk_source_tokens",
        "chunk_width",
        "document_count",
        "source_tokens",
        "complete_job_seconds",
        "documents_per_second",
        "source_tokens_per_second",
        "documents_per_allocated_gpu_hour",
        *WORK_AWARE_METRICS,
    )
    work_rows = [
        {key: run[key] for key in work_columns if key in run}
        for run in data["runs"]
    ]
    _write_csv(
        output / "work-aware.csv", work_rows, scope=scope, columns=work_columns
    )

    _write_csv(
        output / "policy-pairs.csv",
        _policy_pair_rows(report),
        scope=scope,
        columns=(
            "pair_key",
            "manifest_sha256",
            "profile",
            "gpu_workers",
            "partitions",
            "repetition",
            "equal_count_run",
            "token_balanced_run",
            "equal_count_state",
            "token_balanced_state",
            "available",
            "seconds_saved",
            "log_time_ratio",
            "start_gap_seconds",
        ),
    )

    if "execution_policy_comparisons" in report:
        pairs = [
            dict(comparison_id=group["id"], **pair)
            for group in report["execution_policy_comparisons"]
            for pair in group["repetitions"]
        ]
        _write_csv(
            output / "execution-policy-pairs.csv", pairs, scope=scope,
            columns=("comparison_id", "repetition", "seconds_saved", "speedup"),
        )

    summaries, observations = [], []

    for point in data["comparisons"]:
        common = {
            key: value
            for key, value in point.items()
            if key not in {"statistics", "observations"}
        }
        summaries.append(dict(**common, **point["statistics"]))
        observations.extend(dict(**common, **row) for row in point["observations"])

    fields = ("kind", "comparison_id", "series", "level", "metric")
    _write_csv(
        output / "comparison-summary.csv", summaries, scope=scope, columns=fields
    )
    _write_csv(
        output / "comparison-observations.csv",
        observations,
        scope=scope,
        columns=fields,
    )
    title = (
        PURPOSES[data["purpose"]]
        + ": "
        + data["campaign_id"]
        + ("; INCOMPLETE" if not data["complete"] else "")
    )
    _write_tex(
        output / "conditions.tex",
        title,
        ("Condition", "n/planned", "Job s: median [min,max]", "Docs/s", "ROUGE-L"),
        [
            (
                row["condition_id"],
                f"{row['completed_repetitions']}/{row['expected_repetitions']}",
                _range(row["statistics"]["complete_job_seconds"]),
                _number(row["statistics"]["documents_per_second"]["median"]),
                _number(row["statistics"]["rouge_l_f1"]["median"]),
            )
            for row in data["conditions"]
        ],
        r"p{0.31\linewidth}rrrr",
    )
    _write_tex(
        output / "comparisons.tex",
        title,
        ("Comparison", "Metric", "Level", "n/planned", "Median [min,max]"),
        [
            (
                f"{row['kind']}: {row['comparison_id']} ({row['series']})",
                row["metric"].replace("_", " "),
                row["level"],
                f"{row['statistics']['n']}/{row['expected_repetitions']}",
                _range(row["statistics"]),
            )
            for row in data["comparisons"]
        ],
        r"p{0.29\linewidth}p{0.25\linewidth}rrr",
    )


def _save_exporter(output):
    save_source_snapshot(output)
    hashes = read_json(output / "source-hashes.json")
    for name in (
        "pyproject.toml",
        "uv.lock",
        ".python-version",
        "scripts/export_results.py",
        "scripts/analyze_run.py",
    ):
        target = output / "source" / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((ROOT / name).read_bytes())
        hashes[name] = file_sha256(target)

    (output / "source-hashes.json").write_bytes(json_bytes(hashes))


def export_campaign(campaign, output):
    """Leave the campaign unchanged; publish only a complete derived export."""
    campaign, output = Path(campaign).resolve(), Path(output).absolute()

    if output.exists() or output.is_symlink():
        raise FileExistsError("Export output must be a new directory")

    if output.resolve().is_relative_to(campaign):
        raise ValueError("Write exports outside the retained campaign")

    with campaign_lock(campaign):
        inputs = _input_hashes(campaign)
        report, data = collect_export_data(campaign)
        output.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(
            prefix=".result-export-", dir=output.parent
        ) as temporary:
            staged = Path(temporary)
            write_new(staged / "campaign-summary.json", report)
            write_new(staged / "plot-data.json", data)

            if "analysis_plan" in data:
                protocol = campaign / data["analysis_plan"]["path"]
                (staged / "analysis-plan.json").write_bytes(protocol.read_bytes())

            write_new(
                staged / "metric-definitions.json",
                dict(
                    format_version=1,
                    metrics={
                        **METRIC_DEFINITIONS,
                        "work_chunk_calls": "Logical source-chunk summarization requests; a tensor batch can contain several requests.",
                        "work_merge_calls": "Logical merge requests; merges use width one.",
                        "work_generated_tokens": "Generated tokens across all chunk and merge requests, including intermediate summaries.",
                        "log_time_ratio": "Natural logarithm ln(T_A / T_B), using matched complete-job times. Positive means B completed sooner; zero means equal time.",
                        "start_gap_seconds": "Absolute difference between the original A/B driver start wall timestamps, in seconds; not an idle interval.",
                    },
                    interpretation=[
                        "Complete-job throughput includes preparation and startup; summed generation intervals are a different denominator.",
                        "Changing chunk size changes the prescribed graph and generated work. Its timing ratio is a pipeline configuration tradeoff.",
                        "Generated tokens measure execution work, not useful summary content or factual correctness.",
                        "Device samples cover initialization through completion and are device-wide; polling can miss instantaneous memory peaks.",
                        "PyTorch allocated and reserved peaks are distinct from sampled device memory; per-worker maxima need not occur together.",
                        "Worker drain intervals and no-generation windows do not establish physical GPU idleness or causal scheduling overhead.",
                        "Only validated successful runs have performance values. Missing or failed observations stay unavailable; a zero denominator is not reported as zero throughput.",
                    ],
                ),
            )
            write_tables(data, report, staged / "tables")
            figures = render_figures(data, staged / "figures")
            _save_exporter(staged)

            if _input_hashes(campaign) != inputs:
                raise ValueError(
                    "Campaign evidence changed during export; stop writers and try again"
                )

            provenance = dict(
                format_version=1,
                campaign_id=data["campaign_id"],
                purpose=data["purpose"],
                complete=data["complete"],
                input_files=inputs,
                figures=figures,
                environment=dict(
                    python=platform.python_version(),
                    system=platform.system(),
                    machine=platform.machine(),
                    packages={
                        name: metadata.version(name)
                        for name in ("matplotlib", "numpy", "pillow")
                    },
                ),
                representative_run_rule="Nearest median accepted complete-job time per condition; ties use repetition then run ID.",
                representative_runs={
                    row["condition_id"]: row["run_id"] for row in data["diagnostics"]
                },
                interpretation=[
                    "Only freshly validated successful runs supply numeric observations.",
                    "NA and n=0 preserve unavailable data; ranges describe observed min/max, not confidence intervals.",
                    "Matched contrasts use each comparison's existing paired repetitions and baseline rules.",
                    "Nested phases and dependency rows may overlap; do not add them into job wall time.",
                    "Work-aware rates and diagnostics use the definitions and denominators in metric-definitions.json.",
                    "Calibration/development exports are not benchmark findings; manual quality review status remains explicit.",
                ],
                output_files={
                    path.relative_to(staged).as_posix(): file_sha256(path)
                    for path in sorted(staged.rglob("*"))
                    if path.is_file()
                },
            )

            if "analysis_plan" in data:
                provenance["analysis_plan"] = data["analysis_plan"]

            write_new(staged / "provenance.json", provenance)
            output.mkdir()
            try:
                for child in staged.iterdir():
                    child.rename(output / child.name)
            except BaseException:
                shutil.rmtree(output)
                raise

    return provenance
