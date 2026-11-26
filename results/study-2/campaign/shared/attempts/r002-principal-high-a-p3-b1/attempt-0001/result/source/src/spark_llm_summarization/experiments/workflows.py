"""Run local analysis workflows while retaining evidence and quality decisions."""

from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys
from typing import TYPE_CHECKING

from spark_llm_summarization.artifacts import file_sha256, json_bytes, read_json
from spark_llm_summarization.experiments.bundles import extract_bundle, verify_bundle
from spark_llm_summarization.experiments.raw_cache import RawResultCache

if TYPE_CHECKING:
    from spark_llm_summarization.experiments.catalog import StudyProfile


def _output_path(root: Path, output: Path, protected=()) -> Path:
    output = Path(output)
    if not output.is_absolute():
        output = root / output

    if output.exists() or output.is_symlink():
        raise FileExistsError(f"Workflow output must be a new directory: {output}")

    output = output.resolve()
    if output.is_relative_to(root):
        relative = output.relative_to(root)
        if not relative.parts or relative.parts[0] not in {"results", "tmp"}:
            raise ValueError(
                "Write generated outputs under results/ or tmp/ in this checkout"
            )

    retained = [
        root / name for name in ("evidence", "configs", "src", "scripts", "docs")
    ]
    for directory in (*retained, *protected):
        if output.is_relative_to(Path(directory).resolve()):
            raise ValueError(
                f"Write workflow output outside retained inputs: {directory}"
            )

    return output


def _save_receipt(output: Path, receipt: dict) -> None:
    temporary = output / ".workflow.json.tmp"
    temporary.write_bytes(json_bytes(receipt))
    temporary.replace(output / "workflow.json")


def _start(output: Path, kind: str) -> dict:
    output.mkdir(parents=True)
    receipt = dict(
        format_version=1,
        workflow=kind,
        execution="running",
        reproduction="not_assessed",
        quality="not_assessed",
        campaigns={},
        steps=[],
    )
    _save_receipt(output, receipt)
    return receipt


def _run_script(
    root: Path,
    source: Path,
    output: Path,
    receipt: dict,
    name: str,
    arguments: list[str],
    python: str,
    *,
    allowed=(0,),
) -> int:
    command = [python, str(source / "scripts" / name), *arguments]
    log = output / "logs" / f"{len(receipt['steps']) + 1:02d}-{Path(name).stem}.log"
    log.parent.mkdir(exist_ok=True)
    environment = dict(
        os.environ,
        PYTHONPATH=str(source / "src"),
        PYTHONDONTWRITEBYTECODE="1",
        MPLCONFIGDIR=str(output / "cache/matplotlib"),
    )
    step = dict(command=command, log=str(log), state="running")
    receipt["steps"].append(step)
    _save_receipt(output, receipt)
    print(f"Running {name}; log: {log}")

    try:
        with log.open("x") as stream:
            result = subprocess.run(
                command,
                cwd=root,
                env=environment,
                stdout=stream,
                stderr=subprocess.STDOUT,
                check=False,
            )
    except Exception:
        step["state"] = "failed"
        _save_receipt(output, receipt)
        raise

    step.update(exit_code=result.returncode, state="complete")
    if result.returncode not in allowed:
        step["state"] = "failed"
        _save_receipt(output, receipt)
        raise subprocess.CalledProcessError(result.returncode, command)

    _save_receipt(output, receipt)
    return result.returncode


def _quality(
    root: Path,
    source: Path,
    campaign: Path,
    name: str,
    output: Path,
    receipt: dict,
    requirements: Path | None,
    python: str,
) -> dict:
    destination = output / f"{name}-quality"
    arguments = ["--campaign", str(campaign), "--output", str(destination)]
    if requirements is not None:
        arguments.extend(("--requirements", str(requirements)))

    exit_code = _run_script(
        root,
        source,
        output,
        receipt,
        "validate_summaries.py",
        arguments,
        python,
        allowed=(0, 1, 3),
    )
    report_path = destination / "quality-report.json"
    if not report_path.is_file():
        raise ValueError(
            f"Quality evaluation produced no report; inspect {output / 'logs'}"
        )

    report = read_json(report_path)
    status = "not_assessed"
    if requirements is not None:
        status = report.get("acceptance", {}).get("status")
        expected = {"pass": 0, "fail": 1, "inconclusive": 3}.get(status)
        if expected != exit_code:
            raise ValueError("Quality report and evaluator exit status disagree")
    elif exit_code != 0:
        raise subprocess.CalledProcessError(exit_code, "validate_summaries.py")

    return dict(
        status=status,
        exit_code=exit_code,
        requirements=str(requirements) if requirements is not None else None,
        report=str(report_path),
    )


def _finish(output: Path, receipt: dict) -> int:
    statuses = [row["quality"]["status"] for row in receipt["campaigns"].values()]
    if "fail" in statuses:
        quality, exit_code = "fail", 1
    elif "inconclusive" in statuses:
        quality, exit_code = "inconclusive", 3
    elif statuses and all(status == "pass" for status in statuses):
        quality, exit_code = "pass", 0
    elif statuses and any(status == "pass" for status in statuses):
        quality, exit_code = "partial", 0
    else:
        quality, exit_code = "not_assessed", 0

    receipt.update(execution="complete", quality=quality, exit_code=exit_code)
    _save_receipt(output, receipt)
    print(f"Workflow complete; quality: {quality}; receipt: {output / 'workflow.json'}")
    return exit_code


def _failed(output: Path, receipt: dict, error: Exception) -> None:
    receipt.update(execution="failed", error=str(error), exit_code=1)
    _save_receipt(output, receipt)


def _check_hashes(directory: Path, expected: dict, *, exclude=()) -> int:
    if not isinstance(expected, dict) or not expected:
        raise ValueError("Scientific output manifest is empty or invalid")

    checked = 0
    for name, checksum in expected.items():
        if name in exclude:
            continue

        path = directory / name
        if (
            Path(name).is_absolute()
            or ".." in Path(name).parts
            or path.is_symlink()
            or not path.resolve().is_relative_to(directory.resolve())
            or not path.is_file()
            or file_sha256(path) != checksum
        ):
            raise ValueError(f"Reproduction file is missing, changed or unsafe: {path}")

        checked += 1

    if not checked:
        raise ValueError("Scientific output manifest has no comparable files")

    return checked


def _saved_source(root: Path, metadata: dict) -> Path:
    source = root / metadata["analysis_source"]
    for name in ("analysis-source-hashes.json", "analysis-entrypoints.json"):
        _check_hashes(source, read_json(source.parent / name))

    return source


def _export_and_score(
    root, source, campaign, name, output, receipt, requirements, python
):
    """Export one copied campaign and retain its declared quality decision."""
    _run_script(
        root,
        source,
        output,
        receipt,
        "export_results.py",
        ["--campaign", str(campaign), "--output", str(output / f"{name}-export")],
        python,
    )
    quality = _quality(
        root, source, campaign, name, output, receipt, requirements, python
    )
    receipt["campaigns"][name] = dict(export="complete", quality=quality)
    _save_receipt(output, receipt)


def _cohort_source(root: Path, metadata: dict, reference: dict) -> None:
    """Check the recorded analyzer before using maintained or standalone code."""
    kind = metadata["kind"]
    if kind == "execution_policy":
        source = root / metadata["analysis_source"] / "analyze.py"
        expected = reference["files_sha256"]["analysis-source/analyze.py"]
    elif kind == "workload_scaling":
        source = root / metadata["analysis_source"] / "analyze.py"
        hashes = [
            checksum
            for name, checksum in reference["input_sha256"].items()
            if Path(name).name == "analyze.py"
        ]
        if len(hashes) != 1:
            raise ValueError("Saved workload analysis has ambiguous source provenance")

        expected = hashes[0]
    elif kind in {"input_shape", "chunk_size"}:
        module = "input_volume_review" if kind == "input_shape" else "chunk_size_review"
        source = root / "src/spark_llm_summarization/experiments" / f"{module}.py"
        expected = reference["source_sha256"]
    else:
        return

    if source.is_symlink() or not source.is_file() or file_sha256(source) != expected:
        raise ValueError(f"Retained analysis source is missing or changed: {source}")


def _cohort_analysis(root, metadata, campaign, name, output, receipt, python):
    """Run the existing cohort-specific analyzer with its original input layout."""
    kind = metadata["kind"]
    diagnostics = output / "diagnostics"
    source = root
    if kind == "execution_policy":
        script = str(root / metadata["analysis_source"] / "analyze.py")
        arguments = [
            "--campaign",
            str(campaign),
            "--quality",
            str(output / f"{name}-quality"),
            "--output",
            str(diagnostics / "stage-diagnostics.json"),
        ]
    elif kind == "workload_scaling":
        script = str(root / metadata["analysis_source"] / "analyze.py")
        arguments = [
            "--campaign",
            str(campaign),
            "--export",
            str(output / f"{name}-export"),
            "--quality",
            str(output / f"{name}-quality"),
            "--control",
            str(output / "control"),
            "--output",
            str(diagnostics),
        ]
    elif kind == "compute_policy":
        source = output / "analyzer"
        script = "analyze_compute_policy.py"
        arguments = ["--analysis-root", str(output), "--output", str(diagnostics)]
    elif kind == "input_shape":
        script = "analyze_input_volume.py"
        arguments = [
            "--analysis-root",
            str(output),
            "--purpose",
            "benchmark",
            "--output",
            str(diagnostics),
        ]
    else:
        script = "analyze_chunk_sizes.py"
        arguments = [
            "--analysis-root",
            str(output),
            "--deferrals",
            str(root / metadata["deferrals"]),
            "--output",
            str(diagnostics),
        ]

    _run_script(root, source, output, receipt, script, arguments, python)


def _reproduce_cohort(root, profile, output, python):
    metadata = profile.reproduction
    reference = read_json(root / metadata["provenance"])
    _cohort_source(root, metadata, reference)
    for values in metadata["campaigns"].values():
        verify_bundle(root / values["archive"])
        if not (root / values["requirements"]).is_file():
            raise FileNotFoundError(root / values["requirements"])

    for key in ("control_archive", "analysis_archive"):
        if key in metadata:
            verify_bundle(root / metadata[key])

    if metadata["kind"] == "chunk_size":
        from spark_llm_summarization.experiments.study_remote import read_deferrals

        read_deferrals(root / metadata["deferrals"])

    receipt = _start(output, "reproduce")
    receipt["study"] = profile.id
    try:
        if "control_archive" in metadata:
            extract_bundle(root / metadata["control_archive"], output / "control")

        if "analysis_archive" in metadata:
            source = output / "analyzer"
            extract_bundle(root / metadata["analysis_archive"], source)
            module = (
                source / "src/spark_llm_summarization/experiments/compute_review.py"
            )
            if file_sha256(module) != reference["source_sha256"]:
                raise ValueError(
                    "Saved compute-policy analyzer differs from provenance"
                )

        for name, values in metadata["campaigns"].items():
            campaign = output / "evidence" / name
            extract_bundle(root / values["archive"], campaign)
            _export_and_score(
                root,
                campaign / "source",
                campaign,
                name,
                output,
                receipt,
                root / values["requirements"],
                python,
            )
            _cohort_analysis(root, metadata, campaign, name, output, receipt, python)

        kind = metadata["kind"]
        if kind == "execution_policy":
            expected = {
                "stage-diagnostics.json": reference["files_sha256"][
                    "stage-diagnostics.json"
                ]
            }
        else:
            expected = reference[
                "output_sha256" if kind == "workload_scaling" else "output_files"
            ]

        count = _check_hashes(
            output / "diagnostics", expected, exclude=("source-hashes.json",)
        )
        receipt.update(reproduction="matched", compared_scientific_files=count)
    except Exception as error:
        receipt["reproduction"] = "failed"
        _failed(output, receipt, error)
        raise

    return _finish(output, receipt)


def reproduce(
    root: Path,
    profile: StudyProfile,
    output: Path,
    *,
    python: str = sys.executable,
) -> int:
    """Recompute a registered saved study and compare its scientific output hashes.

    Exit 3 preserves an inconclusive declared quality decision after successful
    reproduction. It is not a quality pass. Exceptions identify processing errors.
    """
    root = Path(root).resolve()
    output = _output_path(root, output)
    metadata = profile.reproduction
    if not metadata:
        raise ValueError(
            f"No archived reproduction recipe is registered for {profile.id}"
        )

    if metadata.get("kind", "principal") != "principal":
        return _reproduce_cohort(root, profile, output, python)

    source = _saved_source(root, metadata)
    campaigns = metadata["campaigns"]
    for values in campaigns.values():
        verify_bundle(root / values["archive"])
        if not (root / values["requirements"]).is_file():
            raise FileNotFoundError(root / values["requirements"])

    reference = read_json(root / metadata["provenance"])
    receipt = _start(output, "reproduce")
    receipt["study"] = profile.id
    try:
        for name, values in campaigns.items():
            campaign = output / "evidence" / name
            extract_bundle(root / values["archive"], campaign)
            _export_and_score(
                root,
                source,
                campaign,
                name,
                output,
                receipt,
                root / values["requirements"],
                python,
            )

        _run_script(
            root,
            source,
            output,
            receipt,
            "analyze_study.py",
            ["--analysis-root", str(output)],
            python,
        )
        count = _check_hashes(
            output / "diagnostics",
            reference["output_files"],
            exclude=("source-hashes.json",),
        )
        receipt.update(reproduction="matched", compared_scientific_files=count)
    except Exception as error:
        receipt["reproduction"] = "failed"
        _failed(output, receipt, error)
        raise

    return _finish(output, receipt)


def analyze(
    root: Path,
    campaigns: dict[str, Path],
    output: Path,
    requirements: dict[str, Path] | None = None,
    *,
    python: str = sys.executable,
) -> int:
    """Export collected local campaigns and evaluate their accepted summaries.

    Missing declared requirements leave quality acceptance unassessed, even when
    metric calculation succeeds. Each campaign must be a stopped local copy.
    """
    root = Path(root).resolve()
    if not campaigns:
        raise ValueError("Select at least one collected campaign to analyze")

    requirements = requirements or {}
    unknown = requirements.keys() - campaigns.keys()
    if unknown:
        raise ValueError(f"Requirements name unselected campaigns: {sorted(unknown)}")

    resolved = {}
    for name, path in campaigns.items():
        if not name or Path(name).name != name or name in {".", ".."}:
            raise ValueError(f"Invalid campaign name: {name}")

        campaign = Path(path)
        if not campaign.is_absolute():
            campaign = root / campaign

        if not (campaign / "plan.json").is_file():
            raise FileNotFoundError(f"Collected campaign plan is missing: {campaign}")

        resolved[name] = campaign.resolve()

    resolved_requirements = {}
    for name, path in requirements.items():
        requirement = Path(path)
        if not requirement.is_absolute():
            requirement = root / requirement

        if not requirement.is_file():
            raise FileNotFoundError(
                f"Declared quality requirements are missing: {requirement}"
            )

        resolved_requirements[name] = requirement

    output = _output_path(root, output, resolved.values())
    receipt = _start(output, "analyze")
    try:
        for name, campaign in resolved.items():
            cache = RawResultCache(campaign.parent, campaign.name)
            with cache.materialize_campaign():
                _export_and_score(
                    root,
                    root,
                    campaign,
                    name,
                    output,
                    receipt,
                    resolved_requirements.get(name),
                    python,
                )
    except Exception as error:
        _failed(output, receipt, error)
        raise

    return _finish(output, receipt)


def publication(
    root: Path,
    action: str,
    output: Path | None = None,
    *,
    python: str = sys.executable,
) -> int:
    """Build or check maintained publication artifacts without publishing changes."""
    root = Path(root).resolve()
    scripts = {
        "build": "build_report.py",
        "assets": "render_report_figures.py",
        "check": "check_publication.py",
    }
    if action not in scripts:
        raise ValueError(f"Unknown publication action: {action}")

    if output is None:
        if action != "check":
            raise ValueError(
                "Publication build and assets actions need a new output directory"
            )

        result = subprocess.run(
            [python, str(root / "scripts" / scripts[action])],
            cwd=root,
            check=True,
        )
        return result.returncode

    output = _output_path(root, output)
    receipt = _start(output, f"publication-{action}")
    arguments = []
    if action in {"build", "assets"}:
        directory = "report" if action == "build" else "assets"
        arguments = ["--output", str(output / directory)]

    try:
        _run_script(root, root, output, receipt, scripts[action], arguments, python)
    except Exception as error:
        _failed(output, receipt, error)
        raise

    return _finish(output, receipt)
