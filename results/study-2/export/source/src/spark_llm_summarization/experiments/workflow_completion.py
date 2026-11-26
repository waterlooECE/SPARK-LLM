"""Keep processing completion separate from an inconclusive quality decision."""

from pathlib import Path

from ..artifacts import file_sha256, read_json


def require_completed_workflow(
    study: Path,
    workflow: dict | None,
    *,
    campaign: str,
    campaign_id: str,
    requirements_sha256: str,
    required_pairs: int,
) -> dict:
    """Accept exit three only with complete, structurally valid quality evidence.

    Return the original outcome so callers retain the inconclusive classification.
    Successful checkpoint counts and full campaign audits remain caller checks.
    """
    if (
        not workflow
        or workflow.get("active")
        or workflow.get("state") != "complete"
        or workflow.get("controller") != "study_complete"
        or workflow.get("exit_code") not in (0, 3)
    ):
        raise ValueError("Predecessor workflow did not finish processing")

    if workflow["exit_code"] == 0:
        if workflow.get("quality") in {"failed", "inconclusive"} or workflow.get(
            "analysis_exit_code"
        ) not in (None, 0):
            raise ValueError("Workflow success contradicts its quality decision")

        return workflow

    if (
        workflow.get("quality") != "inconclusive"
        or workflow.get("analysis_exit_code") != 3
        or not workflow.get("analysis_output")
        or required_pairs <= 0
    ):
        raise ValueError("Exit three lacks its declared inconclusive analysis")

    analysis_root = Path(workflow["analysis_output"]).resolve()
    if not analysis_root.is_relative_to(Path(study).resolve() / "analysis"):
        raise ValueError("Analysis is outside the selected study")

    analysis = read_json(analysis_root / "workflow.json")
    if (
        analysis.get("execution") != "complete"
        or analysis.get("quality") != "inconclusive"
        or analysis.get("exit_code") != 3
    ):
        raise ValueError("Analysis did not complete with its recorded decision")

    selected = analysis["campaigns"][campaign]
    decision = selected["quality"]
    if (
        selected.get("export") != "complete"
        or decision.get("status") != "inconclusive"
        or decision.get("exit_code") != 3
        or file_sha256(Path(decision["requirements"])) != requirements_sha256
    ):
        raise ValueError("Analysis differs from the frozen quality requirements")

    report_path = Path(decision["report"]).resolve()
    if not report_path.is_relative_to(analysis_root):
        raise ValueError("Quality report is outside the completed analysis")

    report = read_json(report_path)
    acceptance = report["acceptance"]
    comparisons = acceptance["comparisons"]
    if (
        report.get("campaign_id") != campaign_id
        or report.get("campaign_complete") is not True
        or report.get("unscored_runs")
        or acceptance.get("requirements_sha256") != requirements_sha256
        or acceptance.get("status") != "inconclusive"
        or acceptance.get("structural_validation") != "pass"
        or acceptance.get("relative_output_preservation") != "inconclusive"
        or acceptance.get("required_comparisons") != required_pairs
        or acceptance.get("assessed_comparisons") != required_pairs
        or len(comparisons) != required_pairs
    ):
        raise ValueError("Inconclusive analysis lacks complete structural validation")

    for comparison in comparisons:
        if (
            comparison.get("structural_validation") != "pass"
            or comparison.get("baseline_state") != "success"
            or comparison.get("candidate_state") != "success"
            or comparison.get("status") not in {"pass", "inconclusive"}
        ):
            raise ValueError("A required quality comparison failed or is unavailable")

    return workflow
