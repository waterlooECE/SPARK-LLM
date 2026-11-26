"""Checked report observations and publication from retained study diagnostics."""

import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import tempfile

from .publication.inputs import INPUT_FILES, PublicationInputs


ROOT = Path(__file__).resolve().parents[2]
OBSERVATIONS = "docs/report/data/length-scaling.json"
STUDY_RESULTS = "docs/report/data/completed-study.json"
OBSERVATION_FIGURE = "evidence/length-scaling/worker-tail.pdf"


def sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def checked_observations(path: Path, *, root: Path = ROOT) -> dict:
    """Require every scalar condition and repetition before deriving report tables."""
    data = _read_json(Path(path))
    rows = data.get("observations", [])
    expected = {
        (profile, policy, workers, repetition)
        for profile in ("low", "moderate", "high")
        for policy in ("equal_count", "token_balanced")
        for workers in (1, 2, 3)
        for repetition in (1, 2, 3)
    }
    digest = hashlib.sha256(
        json.dumps(rows, sort_keys=True, allow_nan=False).encode()
    ).hexdigest()

    if (
        data.get("format_version") != 2
        or data.get("kind") != "completed_stage"
        or data.get("purpose") != "benchmark"
        or data.get("stage") != "length-scaling"
        or data.get("stage_complete") is not True
        or data.get("repetitions") != [1, 2, 3]
        or data.get("planned_repetitions") != 3
        or data.get("source_campaign_complete") is not False
        or data.get("observations_per_condition") != 3
        or not re.fullmatch(r"[a-f0-9]{20}", data.get("campaign_id", ""))
        or digest != data.get("records_sha256")
        or len(rows) != len(expected)
        or len({row["run_id"] for row in rows}) != len(expected)
        or {
            (r["profile"], r["policy"], r["gpu_workers"], r["repetition"]) for r in rows
        }
        != expected
        or not all(
            data.get("validation", {}).get(key) is True
            for key in (
                "raw_metrics_and_rouge_revalidated",
                "regenerated_summary_byte_identical",
                "exact_chunk_and_merge_counts",
            )
        )
    ):
        raise ValueError("Invalid, altered or incomplete scalar-stage observations")

    if (
        data.get("validation", {}).get("required_output_preservation_pairs") != 63
        or data.get("validation", {}).get("unique_summary_triples") != 144
    ):
        raise ValueError("The scalar stage needs all 63 required output comparisons")

    if data.get("figure_sha256") != {
        "worker-tail.pdf": sha256(root / OBSERVATION_FIGURE)
    }:
        raise ValueError("Worker-tail figure differs from its checked observations")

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
            not row["run_id"].startswith(f"r{row['repetition']:03d}-")
            or type(duration) not in (int, float)
            or not math.isfinite(duration)
            or duration <= 0
            or type(row["gpu_workers"]) is not int
            or row["document_count"] != controls["documents_per_run"]
            or row["source_tokens"] != controls["source_tokens_per_run"]
            or row["spark_failed_tasks"] != 0
            or row["spark_retried_tasks"] != 0
            or any(
                not 0 <= row[key] <= 1
                for key in ("rouge1_f1", "rouge2_f1", "rouge_l_f1")
            )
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

        if (
            any(
                not math.isfinite(row[key]) or row[key] < 0
                for key in (
                    "execution_phase_seconds",
                    "outside_execution_seconds",
                    "initialization_warmup_seconds",
                    "corpus_preparation_seconds",
                    "partition_assignment_ms",
                    "summed_generation_seconds",
                    "merge_generation_percent",
                    "average_worker_drain_seconds",
                    "final_worker_only_seconds",
                )
            )
            or not math.isclose(
                row["execution_phase_seconds"] + row["outside_execution_seconds"],
                duration,
                rel_tol=1e-12,
            )
            or row["gpu_sample_errors"] != 0
        ):
            raise ValueError("Observation timing phases or instrumentation are invalid")

    for profile in ("low", "moderate", "high"):
        selected = [row for row in rows if row["profile"] == profile]

        if any(
            not re.fullmatch(r"[a-f0-9]{64}", row["summary_set_sha256"])
            for row in selected
        ):
            raise ValueError("Observation output checksums are missing")

        for key in (
            "summary_set_sha256",
            "generated_tokens",
            "chunk_calls",
            "merge_calls",
            "rouge1_f1",
            "rouge2_f1",
            "rouge_l_f1",
        ):
            if len({row[key] for row in selected}) != 1:
                raise ValueError(
                    "The reported within-workload output equality does not hold"
                )

    return data


def _report_quality(quality: dict) -> dict:
    """Keep recorded decisions and paired scores without duplicating document rows."""
    records = {}

    for label, source in quality.items():
        records[label] = dict(
            acceptance={
                key: value
                for key, value in source["acceptance"].items()
                if key != "comparisons"
            },
            comparisons=[
                {key: value for key, value in pair.items() if key != "per_document"}
                for pair in source["comparisons"]
            ],
        )

    return records


def checked_study_results(
    path: Path, *, root: Path = ROOT, observations_path: Path | None = None
) -> dict:
    """Bind all completed-study values and explicit quality decisions to retained diagnostics."""
    data = _read_json(Path(path))
    rows = data["observations"]
    scalar_conditions = {
        f"{profile}-{policy}-p{workers}-b1"
        for profile in ("low", "moderate", "high")
        for policy in ("a", "b")
        for workers in (1, 2, 3)
    }
    principal = (
        scalar_conditions
        | {f"high-{policy}-p3-kp" for policy in ("a", "b")}
        | {
            f"{profile}-{policy}-p3-bhigh"
            for profile in ("low", "high")
            for policy in ("a", "b")
        }
    )
    natural = {
        f"natural-{policy}-p3-{width}"
        for policy in ("a", "b")
        for width in ("b1", "bhigh")
    }
    expected = {
        (campaign, condition, repetition)
        for campaign, conditions in (("principal", principal), ("natural", natural))
        for condition in conditions
        for repetition in (1, 2, 3)
    }
    digest = hashlib.sha256(
        json.dumps(rows, sort_keys=True, allow_nan=False).encode()
    ).hexdigest()
    if (
        data.get("format_version") != 1
        or data.get("purpose") != "benchmark"
        or data.get("complete") is not True
        or data.get("repetitions") != [1, 2, 3]
        or len(rows) != 84
        or data.get("records_sha256") != digest
        or {(r["campaign"], r["condition_id"], r["repetition"]) for r in rows}
        != expected
        or data.get("required_reruns") != []
        or data.get("exclusions") != []
    ):
        raise ValueError("Incomplete or altered completed-study observations")

    for name in (
        "study.json",
        "runs.csv",
        "analysis-provenance.json",
        "batching-job-times.pdf",
        "control-audit.json",
    ):
        if sha256(root / "evidence/full-study" / name) != data["provenance"].get(name):
            raise ValueError(f"Completed-study source differs: {name}")
    original = json.loads((root / "evidence/full-study/study.json").read_text())
    if (
        rows != original["observations"]
        or data["treatment_effects"] != original["treatment_effects"]
        or data["review"] != original["conditions"]
    ):
        raise ValueError("Report values differ from the retained diagnostics")

    if data["quality"] != _report_quality(original["quality"]):
        raise ValueError("Report quality decisions differ from the recorded check")

    for quality in data["quality"].values():
        acceptance = quality["acceptance"]
        if (
            acceptance["structural_validation"] != "pass"
            or acceptance["assessed_comparisons"] != acceptance["required_comparisons"]
        ):
            raise ValueError("Every declared quality comparison must be assessed")

    if (
        set(data["quality"]) != {"principal", "natural"}
        or sum(
            q["acceptance"]["required_comparisons"] for q in data["quality"].values()
        )
        != 102
    ):
        raise ValueError("Completed-study quality scope is incomplete")

    scalar = {
        row["run_id"]: row
        for row in checked_observations(
            observations_path or root / OBSERVATIONS, root=root
        )["observations"]
    }
    for row in rows:
        if (
            row["document_count"] != 48
            or row["spark_failed_tasks"] != 0
            or row["spark_retried_tasks"] != 0
            or row["gpu_sample_errors"] != 0
            or not math.isfinite(row["complete_job_seconds"])
            or row["complete_job_seconds"] <= 0
            or not math.isclose(
                row["documents_per_second"],
                48 / row["complete_job_seconds"],
                rel_tol=1e-12,
            )
        ):
            raise ValueError("Completed-study work or throughput is invalid")
        if row["run_id"] in scalar:
            for key in (
                "complete_job_seconds",
                "summary_set_sha256",
                "generated_tokens",
                "rouge_l_f1",
            ):
                if row[key] != scalar[row["run_id"]][key]:
                    raise ValueError("Full study disagrees with the scalar checkpoint")

    return data


def _read_json(path: Path) -> dict:
    data = json.loads(path.read_bytes())

    if not isinstance(data, dict):
        raise ValueError(f"Expected a JSON object: {path.name}")

    return data


def _publication_inputs(root: Path) -> dict[str, str]:
    names = [
        OBSERVATIONS,
        "scripts/publish_report_data.py",
        "src/spark_llm_summarization/report_data.py",
        "src/spark_llm_summarization/publication/inputs.py",
        "src/spark_llm_summarization/artifacts.py",
        *INPUT_FILES,
    ]
    for checkpoint, files in (
        (
            "full-study",
            (
                "study.json",
                "runs.csv",
                "rerun-review.csv",
                "batching-job-times.pdf",
                "batching-job-times.png",
                "analysis-provenance.json",
                "analysis-source-hashes.json",
                "control-audit.json",
                "validation.json",
                "principal.tar.gz.sha256",
                "natural.tar.gz.sha256",
            ),
        ),
        (
            "length-scaling",
            (
                "analysis.json",
                "analysis-provenance.json",
                "validation.json",
                "runs.csv",
                "worker-tail.pdf",
                "study.tar.gz.sha256",
            ),
        ),
    ):
        names.extend(f"evidence/{checkpoint}/{name}" for name in files)

    return {name: sha256(root / name) for name in names}


def _check_archive(archive: Path, expected: str, identities: dict, root: Path) -> None:
    """Match recorded archive identities without opening the raw archive."""
    checksum = Path(str(archive) + ".sha256").read_text().strip()
    name = archive.relative_to(root).as_posix()

    if identities[name] != expected or checksum != expected:
        raise ValueError(f"Archive identity differs from the retained audit: {name}")


def _checked_scalar_source(root: Path, inputs: dict, identities: dict) -> None:
    """Bind the historical audit record to its retained diagnostics, without refitting it."""
    scalar = checked_observations(root / OBSERVATIONS, root=root)
    directory = root / "evidence/length-scaling"
    provenance = _read_json(directory / "analysis-provenance.json")
    analysis = _read_json(directory / "analysis.json")
    audit = _read_json(directory / "validation.json")

    bindings = {
        "evidence_bundle_sha256": "study.tar.gz",
        "audit_validation_sha256": "validation.json",
        "source_csv_sha256": "runs.csv",
        "analysis_provenance_sha256": "analysis-provenance.json",
    }
    sources = inputs | identities
    for field, name in bindings.items():
        if scalar["provenance"][field] != sources[f"evidence/length-scaling/{name}"]:
            raise ValueError(f"Scalar publication source differs: {name}")

    for name in ("analysis.json", "runs.csv"):
        if (
            provenance["output_files"][name]
            != inputs[f"evidence/length-scaling/{name}"]
        ):
            raise ValueError(f"Scalar diagnostic output differs: {name}")

    if (
        provenance.get("inputs_unchanged") is not True
        or scalar["observations"] != analysis["observations"]
        or scalar["provenance"]["quality_report_sha256"]
        != provenance["quality_report_sha256"]
    ):
        raise ValueError("Scalar publication disagrees with its retained diagnostics")

    _check_archive(
        directory / "study.tar.gz", audit["raw_bundle_sha256"], identities, root
    )


def _completed_record(root: Path, inputs: dict, identities: dict) -> dict:
    directory = root / "evidence/full-study"
    provenance = _read_json(directory / "analysis-provenance.json")
    source = _read_json(directory / "study.json")
    audit = _read_json(directory / "validation.json")

    if provenance.get("inputs_unchanged") is not True:
        raise ValueError("Study diagnostics do not attest unchanged inputs")

    if set(provenance["output_files"]) != {
        "study.json",
        "runs.csv",
        "rerun-review.csv",
        "source-hashes.json",
        "batching-job-times.pdf",
        "batching-job-times.png",
    }:
        raise ValueError("Study diagnostic output inventory is incomplete")

    for name, expected in provenance["output_files"].items():
        retained = (
            "analysis-source-hashes.json" if name == "source-hashes.json" else name
        )
        actual = inputs.get(f"evidence/full-study/{retained}")

        if actual != expected:
            raise ValueError(f"Study diagnostic output differs: {name}")

    for name in ("principal.tar.gz", "natural.tar.gz"):
        _check_archive(
            directory / name, audit["raw_bundle_sha256"][name], identities, root
        )

    names = (
        "principal.tar.gz",
        "natural.tar.gz",
        "study.json",
        "runs.csv",
        "analysis-provenance.json",
        "batching-job-times.pdf",
        "control-audit.json",
    )
    sources = inputs | identities
    return dict(
        format_version=1,
        purpose=source["purpose"],
        complete=source["complete"],
        repetitions=sorted({row["repetition"] for row in source["observations"]}),
        observations=source["observations"],
        treatment_effects=source["treatment_effects"],
        review=source["conditions"],
        unique_summary_triples=source["unique_summary_triples"],
        quality=_report_quality(source["quality"]),
        required_reruns=source["required_reruns"],
        exclusions=source["exclusions"],
        provenance={name: sources[f"evidence/full-study/{name}"] for name in names},
        records_sha256=hashlib.sha256(
            json.dumps(source["observations"], sort_keys=True, allow_nan=False).encode()
        ).hexdigest(),
        control_audit=_read_json(directory / "control-audit.json"),
    )


def publish_report_data(output: Path, *, root: Path = ROOT) -> dict:
    """Prepare current report records in a new directory using retained analysis only.

    The historical scalar audit is checked and copied unchanged. The complete
    study record is projected from diagnostics, retaining every run and quality
    decision. No inference, aggregation or raw-evidence revalidation is rerun.
    """
    root, output = Path(root).resolve(), Path(output).absolute()

    if output.exists() or output.is_symlink():
        raise FileExistsError("Report data output must be a new directory")

    if any(
        output.resolve().is_relative_to(root / name)
        for name in ("evidence", "docs/report")
    ):
        raise ValueError(
            "Write report data outside retained evidence and report inputs"
        )

    inputs = _publication_inputs(root)
    compact = PublicationInputs(root)
    identities = {
        name: compact.archive_sha256(name)
        for name in compact.manifest["source_archives"]
    }
    _checked_scalar_source(root, inputs, identities)
    completed = _completed_record(root, inputs, identities)
    output.parent.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(
        prefix=".report-data-", dir=output.parent
    ) as temporary:
        staged = Path(temporary)
        scalar_path = staged / Path(OBSERVATIONS).name
        shutil.copyfile(root / OBSERVATIONS, scalar_path)
        completed_path = staged / Path(STUDY_RESULTS).name
        completed_path.write_text(
            json.dumps(completed, indent=2, allow_nan=False) + "\n"
        )
        checked_study_results(completed_path, root=root, observations_path=scalar_path)
        manifest = dict(
            format_version=1,
            purpose="report_input_publication",
            validation_scope="Checked compact inputs and retained analysis; raw archives not reread",
            source_archives=compact.manifest["source_archives"],
            input_files=inputs,
            output_files={path.name: sha256(path) for path in sorted(staged.iterdir())},
        )
        (staged / "provenance.json").write_text(json.dumps(manifest, indent=2) + "\n")

        if _publication_inputs(root) != inputs:
            raise ValueError("Publication inputs changed during preparation")

        output.mkdir()
        try:
            for path in staged.iterdir():
                os.link(path, output / path.name)
        except BaseException:
            shutil.rmtree(output)
            raise

    return manifest
