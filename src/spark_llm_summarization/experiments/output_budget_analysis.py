"""Compare completed calibration screens without changing their saved evidence."""

from copy import deepcopy
from pathlib import Path

from ..artifacts import digest, file_sha256, fingerprint, read_json, write_new
from .bundles import verify_bundle
from .runner import load_campaign

SHAPES = ("s2048-b1", "s2048-b15", "s30720-b1")
BUDGETS = (256, 512, 1024)
DIRECTORY = "evidence/nebula-output-budget"


def validate_budget_grid(observations: list[dict]) -> None:
    """Require every model, shape and budget with matched source identities."""
    models = {row["model"] for row in observations}
    expected = {
        (model, budget, shape)
        for model in models
        for budget in BUDGETS
        for shape in SHAPES
    }
    keys = [
        (row["model"], row["output_budget"], row["condition"]) for row in observations
    ]
    if (
        models != {"qwen-1p5b", "qwen-7b"}
        or len(keys) != len(set(keys))
        or set(keys) != expected
    ):
        raise ValueError("Budget comparison requires both models and all 18 pilots")

    sources = {row["source_identity_sha256"] for row in observations}
    if len(sources) != 1:
        raise ValueError("Budget pilots use different source/reference reports")

    if len({row["gpu_uuid"] for row in observations}) != 1:
        raise ValueError("Budget pilots use different physical GPUs")

    if len({row["inference_source_sha256"] for row in observations}) != 1:
        raise ValueError("Budget pilots use different inference implementations")

    controls = {}
    for row in observations:
        counts = row["final_call_counts"]
        if (
            row["document_count"] != 24
            or (counts["hit_token_cap"] + counts["eos_reached"] != 24)
            or any(not 0 <= value <= 24 for value in counts.values())
        ):
            raise ValueError("Budget pilot has incomplete final-call coverage")

        key = row["model"], row["condition"]
        previous = controls.setdefault(key, row["fixed_controls_sha256"])
        if previous != row["fixed_controls_sha256"]:
            raise ValueError(
                "Budget pilots changed controls beyond output/merge limits"
            )


def compare_output_budgets(studies: list[Path], output: Path) -> dict:
    """Verify complete local bundles and retain measurements for the three budgets."""
    observations, inputs, archives = [], {}, []
    source_files = {}

    def read(path, study):
        inputs[study.name + "/" + path.relative_to(study).as_posix()] = file_sha256(
            path
        )
        return read_json(path)

    for study in studies:
        study = study.resolve()
        screen = read(study / "screen-plan.json", study)
        status = read(study / "collected-status.json", study)
        if status["state"] != "complete" or (
            status["completed_pilots"] != screen["expected_pilots"]
        ):
            raise ValueError("Only complete, collected budget screens can be compared")

        for archive in status["archives"]:
            path = study / "bundles" / archive["name"]
            if file_sha256(path) != archive["sha256"]:
                raise ValueError("Collected budget archive differs from its receipt")

            verify_bundle(path, directory=study / archive["source"])
            archives.append(dict(study=study.name, **archive))

        for group in screen["groups"]:
            campaign = study / "groups" / group["id"]
            plan = load_campaign(campaign)
            package = campaign / "source/src/spark_llm_summarization"
            paths = [
                path
                for folder in ("summarization", "partitioning", "data")
                for path in (package / folder).rglob("*.py")
            ]
            paths.extend(
                package / name
                for name in (
                    "config.py",
                    "models.py",
                    "execution/pipeline.py",
                    "execution/spark.py",
                    "execution/environment.py",
                    "measurement/metrics.py",
                    "measurement/traces.py",
                    "measurement/quality.py",
                )
            )
            paths.extend(
                campaign / "source/scripts" / name
                for name in (
                    "run_pipeline.py",
                    "submit_cluster.py",
                )
            )
            hashes = {
                path.relative_to(campaign / "source").as_posix(): file_sha256(path)
                for path in sorted(paths)
            }
            inference_source = fingerprint(hashes)
            source_files[inference_source] = hashes

            quality = read(
                study / "analysis" / group["id"] / "quality/quality-report.json", study
            )
            endings = read(
                study / "analysis" / group["id"] / "endings/screen.json", study
            )
            counts = {
                row["condition_id"]: row["counts"] for row in endings["conditions"]
            }
            conditions = {row["id"]: row for row in plan["conditions"]}
            if {row["run_id"] for row in quality["runs"]} != {
                row["run_id"] for row in plan["order"]
            }:
                raise ValueError("Budget quality report omits a planned pilot")

            for run in quality["runs"]:
                condition = conditions[run["condition_id"]]
                config = read(campaign / condition["config"], study)
                manifest = read(campaign / condition["manifest"], study)
                if config["generation"]["max_new_tokens"] != group["budget"]:
                    raise ValueError(
                        "Budget label differs from the frozen configuration"
                    )

                attempt = campaign / "attempts" / run["run_id"] / "attempt-0001"
                outcome = read(attempt / "status.json", study)
                metrics = read(attempt / "result/metrics.json", study)
                pool = read(attempt / "result/worker-pool.json", study)
                gpu_addresses = pool["allocation"][0]["task"]["gpu_addresses"]
                if len(pool["allocation"]) != 1 or len(gpu_addresses) != 1:
                    raise ValueError("Budget comparison requires one allocated GPU")

                finish = read(attempt / "queue/finish.json", study)
                if (
                    not outcome["success"]
                    or finish["exit_code"] != 0
                    or not finish["cleanup_complete"]
                ):
                    raise ValueError(
                        "Budget pilot has no successful allocation outcome"
                    )

                source_identity = [
                    (row["document_id"], row["text_sha256"], row["reference_sha256"])
                    for row in manifest["documents"]
                ]
                summaries = read(attempt / "result/summaries.json", study)
                texts = {row["document_id"]: row["summary"] for row in summaries}
                selected = {row["document_id"]: row for row in manifest["documents"]}
                if (
                    len(texts) != 24
                    or len(run["per_document"]) != 24
                    or set(texts) != set(selected)
                    or {row["document_id"] for row in run["per_document"]} != set(texts)
                ):
                    raise ValueError(
                        "Budget quality report has incomplete summary coverage"
                    )

                for document in run["per_document"]:
                    identifier = document["document_id"]
                    original = selected[identifier]
                    if (
                        document["source_sha256"] != original["text_sha256"]
                        or document["reference_sha256"] != original["reference_sha256"]
                        or document["summary_sha256"]
                        != digest(texts[identifier].encode())
                    ):
                        raise ValueError(
                            "Budget scores refer to different source or summary text"
                        )

                fixed = deepcopy(config)
                del fixed["generation"]["max_new_tokens"]
                del fixed["merge"]["max_source_tokens"]
                observations.append(
                    dict(
                        study=study.name,
                        campaign_id=plan["campaign_id"],
                        group=group["id"],
                        run_id=run["run_id"],
                        model=group["model"],
                        model_identity=config["model"],
                        gpu_uuid=gpu_addresses[0],
                        output_budget=group["budget"],
                        merge_source_tokens=config["merge"]["max_source_tokens"],
                        condition=run["condition_id"],
                        document_count=run["document_count"],
                        source_identity_sha256=fingerprint(source_identity),
                        fixed_controls_sha256=fingerprint(fixed),
                        inference_source_sha256=inference_source,
                        final_call_counts=counts[run["condition_id"]],
                        rouge_mean=run["mean"],
                        per_document=run["per_document"],
                        complete_job_seconds=metrics["complete_job_seconds"],
                        work=metrics["work"],
                        peak_reserved_bytes=max(
                            row["pytorch_peak_reserved_bytes"]
                            for row in metrics["workers"].values()
                        ),
                    )
                )

    validate_budget_grid(observations)
    data = dict(
        format_version=1,
        kind="output_budget_calibration_comparison",
        reports_per_pilot=24,
        timings_per_condition=1,
        observations=sorted(
            observations,
            key=lambda row: (row["model"], row["condition"], row["output_budget"]),
        ),
        source_study_inputs_sha256=inputs,
        inference_source_files_sha256=source_files,
        source_archives=archives,
        interpretation="The same 24 disjoint reports recur across conditions. Single timings are descriptive; collection may overlap later pilots. The 1024-token screen changes the merge-source ceiling and fan-in. ROUGE and stopping flags do not establish factual accuracy.",
    )
    output.mkdir(parents=True, exist_ok=False)
    write_new(output / "comparison.json", data)
    write_new(
        output / "manifest.json",
        dict(
            format_version=1,
            files={"comparison.json": file_sha256(output / "comparison.json")},
            analysis_source_sha256=file_sha256(__file__),
        ),
    )
    return data


def checked_budget_comparison(root: Path) -> dict:
    """Read the compact selection used by publication tables."""
    directory = root / DIRECTORY
    manifest = read_json(directory / "manifest.json")
    path = directory / "comparison.json"
    for name, expected in manifest["files"].items():
        if (
            name not in {"comparison.json", "cases.json"}
            or file_sha256(directory / name) != expected
        ):
            raise ValueError("Published budget comparison or cases changed")

    data = read_json(path)
    validate_budget_grid(data["observations"])
    return data


def budget_stopping_table(data: dict) -> list[list[str]]:
    """Project the final-call counts into one shared report and slide table."""
    indexed = {
        (row["model"], row["condition"], row["output_budget"]): row
        for row in data["observations"]
    }
    table = [["Model", "Source limit × width", "256", "512", "1,024"]]
    for model in ("qwen-1p5b", "qwen-7b"):
        for shape in SHAPES:
            size, width = shape[1:].split("-b")
            counts = [
                str(indexed[model, shape, budget]["final_call_counts"]["hit_token_cap"])
                for budget in BUDGETS
            ]
            table.append(
                [
                    "1.5B" if model == "qwen-1p5b" else "7B",
                    f"{int(size):,} × {width}",
                    *counts,
                ]
            )
    return table
