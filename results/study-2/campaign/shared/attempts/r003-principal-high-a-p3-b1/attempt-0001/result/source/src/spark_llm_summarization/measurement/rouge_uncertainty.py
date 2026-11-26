"""Supplemental paired ROUGE intervals on verified, completed local outputs."""

from collections import defaultdict
from datetime import datetime, timezone
import math
from pathlib import Path
import shutil
import tempfile

from spark_llm_summarization.artifacts import (
    digest,
    file_sha256,
    fingerprint,
    json_bytes,
    read_json,
    save_source_snapshot,
    write_new,
)
from spark_llm_summarization.experiments.runner import load_campaign
from spark_llm_summarization.measurement.summary_validation import (
    METRICS,
    read_requirements,
)


ROOT = Path(__file__).resolve().parents[3]


def _index(records, field, label):
    indexed = {record[field]: record for record in records}
    if not indexed or len(indexed) != len(records):
        raise ValueError(f"Empty or duplicate {field} in {label}")

    return indexed


def _source_differences(baseline, candidate):
    """Keep one source unit per pair and reject conflicting duplicate aliases."""
    before = _index(baseline["per_document"], "document_id", "baseline")
    after = _index(candidate["per_document"], "document_id", "candidate")
    if before.keys() != after.keys():
        raise ValueError("Paired documents differ")

    units = {}
    for identifier, left in before.items():
        right = after[identifier]
        if any(
            left[key] != right[key] for key in ("source_sha256", "reference_sha256")
        ):
            raise ValueError("Paired source/reference content differs")

        scores = []
        for metric in METRICS:
            values = [row["scores"][metric]["fmeasure"] for row in (left, right)]
            if any(
                type(value) not in (int, float)
                or not math.isfinite(value)
                or not 0 <= value <= 1
                for value in values
            ):
                raise ValueError("ROUGE F1 must be finite and between zero and one")

            scores.append(values[1] - values[0])

        record = dict(
            reference_sha256=left["reference_sha256"],
            output_pair=(left["summary_sha256"], right["summary_sha256"]),
            differences=tuple(scores),
        )
        source = left["source_sha256"]
        if source in units and units[source] != record:
            raise ValueError("Duplicate source has conflicting reference or outputs")

        units[source] = record

    return units


def paired_rouge_intervals(
    report: dict, plan: dict, *, resamples: int = 10000, seed: int = 852503
) -> list[dict]:
    """Resample source units after averaging available paired repetitions per source.

    Workload and directed condition pairs remain separate. Repeated appearances
    of a source, including identical outputs, never increase the resampling N.
    Missing partners remain declared and make their group partial or unavailable.
    """
    import numpy as np

    if type(resamples) is not int or resamples < 1 or type(seed) is not int or seed < 0:
        raise ValueError(
            "Use positive integer resamples and a nonnegative integer seed"
        )

    if report["campaign_id"] != plan["campaign_id"]:
        raise ValueError("Quality report and campaign differ")

    runs = {run["run_id"]: run for run in report["runs"]}
    if len(runs) != len(report["runs"]):
        raise ValueError("Duplicate quality run")

    order = _index(plan["order"], "run_id", "frozen order")
    conditions = _index(plan["conditions"], "id", "conditions")
    decisions = report["acceptance"]["comparisons"]
    if not decisions or len(decisions) != report["acceptance"]["required_comparisons"]:
        raise ValueError("Declared quality comparisons are missing")

    grouped, seen_pairs = defaultdict(list), set()
    for decision in decisions:
        identifiers = decision["baseline_run"], decision["candidate_run"]
        if identifiers in seen_pairs or identifiers[0] == identifiers[1]:
            raise ValueError("Duplicate or self quality comparison")

        seen_pairs.add(identifiers)
        baseline, candidate = (order[identifier] for identifier in identifiers)
        if baseline["repetition"] != candidate["repetition"]:
            raise ValueError("Quality partners have different repetitions")

        key = baseline["condition_id"], candidate["condition_id"]
        grouped[key].append(decision)

    results = []
    for key, group in sorted(grouped.items()):
        baseline_condition, candidate_condition = (conditions[name] for name in key)
        if (
            baseline_condition["manifest_sha256"]
            != candidate_condition["manifest_sha256"]
        ):
            raise ValueError("Bootstrap partners must share a frozen workload manifest")

        observations, available, missing = [], [], []
        for decision in group:
            identifiers = decision["baseline_run"], decision["candidate_run"]
            if any(identifier not in runs for identifier in identifiers):
                missing.append(list(identifiers))
                continue

            if decision["structural_validation"] != "pass":
                raise ValueError("Cannot bootstrap a structurally invalid output pair")

            partners = [runs[identifier] for identifier in identifiers]
            for run in partners:
                planned = order[run["run_id"]]
                if any(
                    run[field] != planned[field]
                    for field in ("condition_id", "repetition")
                ):
                    raise ValueError(
                        "Quality run differs from frozen condition/repetition"
                    )

            units = _source_differences(*partners)
            if observations and units.keys() != observations[0].keys():
                raise ValueError("Repeated comparisons have different source units")

            observations.append(units)
            available.append(list(identifiers))

        row = dict(
            baseline_condition=key[0],
            candidate_condition=key[1],
            manifest_sha256=baseline_condition["manifest_sha256"],
            baseline_partitions=baseline_condition["partitions"],
            candidate_partitions=candidate_condition["partitions"],
            planned_pairs=len(group),
            available_pairs=available,
            missing_pairs=missing,
            coverage="partial" if missing else "complete",
            source_units=0,
            metrics=None,
        )
        if not observations:
            row["coverage"] = "unavailable"
            results.append(row)
            continue

        vectors, source_records = [], []
        for source in sorted(observations[0]):
            values = [observation[source] for observation in observations]
            if len({value["reference_sha256"] for value in values}) != 1:
                raise ValueError("Repeated source has different references")

            differences = [
                math.fsum(value["differences"][index] for value in values) / len(values)
                for index in range(len(METRICS))
            ]
            vectors.append(differences)
            source_records.append(
                dict(
                    source_sha256=source,
                    reference_sha256=values[0]["reference_sha256"],
                    paired_repetitions=len(values),
                    distinct_output_pairs=len(
                        {value["output_pair"] for value in values}
                    ),
                    mean_f1_difference=dict(zip(METRICS, differences)),
                )
            )

        matrix = np.asarray(vectors, dtype=float)
        group_seed = int(
            fingerprint(dict(campaign=plan["campaign_id"], pair=key, seed=seed))[:16],
            16,
        )
        rng = np.random.Generator(np.random.PCG64(group_seed))
        sampled_means = np.empty((resamples, len(METRICS)), dtype=float)
        for start in range(0, resamples, 128):
            stop = min(start + 128, resamples)
            indices = rng.integers(0, len(matrix), size=(stop - start, len(matrix)))
            sampled_means[start:stop] = matrix[indices].mean(axis=1)

        intervals = np.quantile(sampled_means, [0.025, 0.975], axis=0, method="linear")
        means = matrix.mean(axis=0)
        row.update(
            source_units=len(matrix),
            source_records=source_records,
            group_seed=group_seed,
            metrics={
                metric: dict(
                    mean_f1_difference=float(means[index]),
                    lower=float(intervals[0, index]),
                    upper=float(intervals[1, index]),
                )
                for index, metric in enumerate(METRICS)
            },
        )
        results.append(row)

    return results


def bootstrap_summary_quality(
    campaign: Path,
    quality: Path,
    output: Path,
    *,
    resamples: int = 10000,
    seed: int = 852503,
) -> dict:
    """Publish a separate source-paired supplement from checksum-verified quality inputs."""
    import numpy as np

    campaign, quality, output = (
        Path(path).resolve() for path in (campaign, quality, output)
    )
    if output.exists() or output.is_symlink():
        raise FileExistsError("Use a new uncertainty output directory")

    if any(output.is_relative_to(path) for path in (campaign, quality)):
        raise ValueError("Write uncertainty outside campaign and quality evidence")

    plan = load_campaign(campaign)
    provenance = read_json(quality / "provenance.json")
    report_path = quality / "quality-report.json"
    if provenance["output_files"].get("quality-report.json") != file_sha256(
        report_path
    ):
        raise ValueError("Quality report checksum differs from its provenance")

    report = read_json(report_path)
    if provenance["campaign_id"] != plan["campaign_id"]:
        raise ValueError("Quality provenance and campaign differ")

    quality_hashes = {
        name: file_sha256(quality / name)
        for name in ("quality-report.json", "provenance.json", "requirements.json")
    }

    requirements, content = read_requirements(quality / "requirements.json", plan)
    declared = [
        [row["baseline_run"], row["candidate_run"]]
        for row in report["acceptance"]["comparisons"]
    ]
    if (
        declared != requirements["comparisons"]
        or digest(content) != report["acceptance"]["requirements_sha256"]
    ):
        raise ValueError("Quality requirements differ from the retained declaration")

    def check_inputs():
        for name, expected in provenance["input_files"].items():
            path = (campaign / name).resolve()
            if not path.is_relative_to(campaign) or file_sha256(path) != expected:
                raise ValueError(f"Quality input changed: {name}")

    check_inputs()
    design = dict(
        recorded_at=datetime.now(timezone.utc).isoformat(),
        status="supplemental_offline_analysis_not_a_prelaunch_timing_protocol",
        method="paired_source_percentile_bootstrap",
        resamples=resamples,
        seed=seed,
        confidence=0.95,
        quantile_method="linear",
        numpy_version=np.__version__,
        rng="PCG64; independent seed derived from campaign and directed condition pair",
        aggregation="Average available paired repetitions within each unique source, then resample sources within each workload/condition pair. Repeated identical outputs do not add source units.",
        direction="candidate minus baseline ROUGE F1",
        limits="Conditional source-sample uncertainty in reference overlap. Not job-time uncertainty, factual accuracy, semantic equivalence or a quality acceptance threshold. Missing partners remain unavailable.",
    )
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(
        prefix=".rouge-bootstrap-", dir=output.parent
    ) as temporary:
        staged = Path(temporary)
        write_new(staged / "bootstrap-design.json", design)
        groups = paired_rouge_intervals(report, plan, resamples=resamples, seed=seed)
        result = dict(
            format_version=1,
            campaign_id=plan["campaign_id"],
            campaign_complete=report["campaign_complete"],
            original_output_acceptance=report["acceptance"]["status"],
            factual_consistency="not_assessed",
            design=design,
            comparisons=groups,
        )
        write_new(staged / "rouge-bootstrap.json", result)
        save_source_snapshot(staged)
        source_hashes = read_json(staged / "source-hashes.json")
        for name in (
            "scripts/bootstrap_rouge.py",
            "pyproject.toml",
            "uv.lock",
            ".python-version",
        ):
            source = ROOT / name
            target = staged / "source" / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, target)
            source_hashes[name] = file_sha256(target)

        (staged / "source-hashes.json").write_bytes(json_bytes(source_hashes))

        write_new(
            staged / "provenance.json",
            dict(
                quality_report_sha256=file_sha256(report_path),
                quality_provenance_sha256=file_sha256(quality / "provenance.json"),
                requirements_sha256=digest(content),
                output_files={
                    path.relative_to(staged).as_posix(): file_sha256(path)
                    for path in staged.rglob("*")
                    if path.is_file()
                },
            ),
        )
        check_inputs()
        for name, expected in quality_hashes.items():
            if file_sha256(quality / name) != expected:
                raise ValueError("Quality evidence changed during uncertainty analysis")

        staged.rename(output)

    return result
