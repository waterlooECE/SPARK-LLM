"""Freeze inputs and paired run order; execute one native Spark application at a time."""

from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime, timezone
import fcntl
import json
import math
import os
from pathlib import Path
import random
import re
import signal
import subprocess
import sys
import time
import tomllib
from types import SimpleNamespace

from spark_llm_summarization.artifacts import (
    digest,
    fingerprint,
    json_bytes,
    read_json,
    write_new,
)
from spark_llm_summarization.config import (
    CONDITION_FIELDS,
    condition_config,
    load_config,
)
from spark_llm_summarization.data.workloads import validate_workload_manifest
from spark_llm_summarization.partitioning.planning import plan_assignments
from spark_llm_summarization.measurement.metrics import build_metrics
from spark_llm_summarization.measurement.quality import (
    saved_quality_inputs,
    score_summaries,
)


ROOT = Path(__file__).resolve().parents[3]


def now():
    return datetime.now(timezone.utc).isoformat()


def comparison_key(config, manifest_sha, *, scaling=False):
    controls = deepcopy(config)
    del controls["execution"]["gpu_workers" if scaling else "partition_policy"]

    if not scaling:
        controls.pop("compute_cost", None)

    return fingerprint(dict(config=controls, manifest_sha256=manifest_sha))[:20]


def paired_order(conditions, *, repetitions, seed, stage_order=None):
    rng, order = random.Random(seed), []

    for stage in stage_order or [None]:
        groups = {}
        for condition in conditions:
            if condition.get("stage") == stage:
                groups.setdefault(condition["pair_key"], []).append(condition["id"])

        for repetition in range(1, repetitions + 1):
            blocks = sorted(groups)
            rng.shuffle(blocks)
            for block in blocks:
                members = sorted(groups[block])
                rng.shuffle(members)
                for identifier in members:
                    row = dict(
                        run_id=f"r{repetition:03d}-{identifier}",
                        condition_id=identifier,
                        repetition=repetition,
                        pair_key=block,
                        order_index=len(order),
                    )

                    if stage is not None:
                        row["stage"] = stage

                    order.append(row)

    return order


def _manifest_identity(manifest, config):
    validate_workload_manifest(manifest)
    expected = {
        key: config["dataset"][key] for key in ("name", "config", "split", "revision")
    }
    tokenizer = manifest["metadata"]["tokenizer"]

    if manifest["metadata"]["dataset"] != expected or (
        tokenizer["name"],
        tokenizer["revision"],
    ) != (config["model"]["name"], config["model"]["revision"]):
        raise ValueError("Manifest and configured dataset/tokenizer differ")

    if any(
        config["runtime"]["packages"].get(name) != version
        for name, version in tokenizer["packages"].items()
    ):
        raise ValueError(
            "Manifest tokenizer package versions differ from configuration"
        )


def freeze_campaign(spec_path, output):
    """No dataset downloads, tokenization or GPU work; preserve all executable inputs."""
    spec_path, output = Path(spec_path).resolve(), Path(output).resolve()
    spec_bytes = spec_path.read_bytes()
    spec = tomllib.loads(spec_bytes.decode())
    allowed = {
        "format_version",
        "base_config",
        "purpose",
        "repetitions",
        "run_order_seed",
        "calibration_manifest",
        "exclusion_rules",
        "conditions",
        "comparisons",
        "compute_cost_model",
        "compute_cost_screen",
        "stage_order",
        "analysis_plan",
        "historical_baseline",
        "run_programme",
    }

    if set(spec) - allowed or spec.get("format_version") != 1:
        raise ValueError("Unknown campaign controls or unsupported format")

    purpose = spec.get("purpose")
    repetitions, seed = spec.get("repetitions"), spec.get("run_order_seed")

    if purpose not in {"development_correctness", "calibration", "benchmark"}:
        raise ValueError(
            "Choose development_correctness, calibration or benchmark purpose"
        )

    if (
        type(repetitions) is not int
        or repetitions < (3 if purpose == "benchmark" else 1)
        or type(seed) is not int
    ):
        raise ValueError(
            "Invalid repetition count/run-order seed; benchmarks require at least three repetitions"
        )

    stage_order = spec.get("stage_order")

    if stage_order is not None:
        if (
            not isinstance(stage_order, list)
            or not stage_order
            or any(
                not isinstance(stage, str)
                or not re.fullmatch(r"[a-z][a-z0-9_-]{0,63}", stage)
                for stage in stage_order
            )
            or len(stage_order) != len(set(stage_order))
        ):
            raise ValueError("stage_order must contain distinct lowercase stage labels")

    rules = spec.get("exclusion_rules", {})

    if not isinstance(rules, dict) or any(
        not re.fullmatch(r"[a-z][a-z0-9_-]*", key)
        or not isinstance(value, str)
        or not value.strip()
        for key, value in rules.items()
    ):
        raise ValueError("Exclusion rules must have named, nonempty definitions")

    if purpose == "benchmark" and (not rules or not spec.get("calibration_manifest")):
        raise ValueError(
            "Benchmarks require a disjoint calibration manifest and predeclared exclusion rules"
        )

    base = load_config(spec_path.parent / spec["base_config"])
    payloads = {"campaign-spec.toml": spec_bytes}

    def retain(category, data):
        sha = digest(data)
        name = f"inputs/{category}/{sha}.json"
        payloads[name] = data

        return name, sha

    analysis_plan = None

    if "analysis_plan" in spec:
        reference = spec["analysis_plan"]

        if not isinstance(reference, str) or not reference.strip():
            raise ValueError("analysis_plan must name a JSON file")

        data = (spec_path.parent / reference).read_bytes()
        protocol = json.loads(data)

        if (
            not isinstance(protocol, dict)
            or type(protocol.get("format_version")) is not int
            or protocol["format_version"] != 1
            or protocol.get("primary_endpoint") != "complete_job_seconds"
            or protocol.get("timing_unit") != "complete_job"
        ):
            raise ValueError(
                "Analysis plan requires format_version 1 and complete-job timing"
            )

        analysis_plan = dict(zip(("path", "sha256"), retain("analysis", data)))

    evidence = None

    if "compute_cost_model" in spec or "compute_cost_screen" in spec:
        if not all(
            key in spec for key in ("compute_cost_model", "compute_cost_screen")
        ):
            raise ValueError("Specify both compute_cost_model and compute_cost_screen")

        evidence = {}
        for kind in ("model", "screen"):
            data = (spec_path.parent / spec["compute_cost_" + kind]).read_bytes()
            retain("compute-cost", data)
            evidence[kind] = json.loads(data)

    historical_baseline = None
    if "historical_baseline" in spec:
        data = (spec_path.parent / spec["historical_baseline"]).read_bytes()
        path, sha = retain("historical-baseline", data)
        historical_baseline = dict(path=path, sha256=sha)

    calibration = None

    if spec.get("calibration_manifest"):
        data = (spec_path.parent / spec["calibration_manifest"]).read_bytes()
        manifest = json.loads(data)
        _manifest_identity(manifest, base)

        if manifest["profile"] != "calibration":
            raise ValueError("Calibration input must have calibration profile")

        calibration = dict(zip(("path", "sha256"), retain("workloads", data)))
        calibration["text_hashes"] = {
            row["text_sha256"] for row in manifest["documents"]
        }

    conditions, identities, names = [], set(), set()

    for row in spec.get("conditions", []):
        if set(row) - CONDITION_FIELDS:
            raise ValueError("Unknown condition controls")

        identifier = row.get("id", "")

        if (
            not isinstance(identifier, str)
            or not re.fullmatch(r"[a-z][a-z0-9_-]{0,63}", identifier)
            or identifier in names
        ):
            raise ValueError("Condition IDs must be unique, short lowercase labels")

        names.add(identifier)

        if stage_order is not None and row.get("stage") not in stage_order:
            raise ValueError("Every condition must name a declared stage")

        if stage_order is None and "stage" in row:
            raise ValueError("Condition stages require stage_order")

        config = condition_config(base, row, evidence=evidence)

        if config["batching"]["formation_wait_ms"] != 0:
            raise ValueError("Adaptive batch-formation waits are not implemented")

        data = (spec_path.parent / row["manifest"]).read_bytes()
        manifest = json.loads(data)
        _manifest_identity(manifest, config)

        if purpose == "calibration" and manifest["profile"] != "calibration":
            raise ValueError("Calibration runs must use calibration documents")

        if purpose == "benchmark":
            if manifest["profile"] == "calibration" or calibration["text_hashes"] & {
                d["text_sha256"] for d in manifest["documents"]
            }:
                raise ValueError("Calibration/evaluation source content overlaps")

        manifest_path, manifest_sha = retain("workloads", data)
        config_path, config_sha = retain("configs", json_bytes(config))
        identity = fingerprint(dict(config=config_sha, manifest=manifest_sha))

        if identity in identities:
            raise ValueError(
                "Duplicate scientific condition; use repetitions instead of duplicate labels"
            )

        identities.add(identity)
        lengths = [
            SimpleNamespace(
                document_id=d["document_id"], token_count=d["source_token_count"]
            )
            for d in manifest["documents"]
        ]
        _, assignment = plan_assignments(
            lengths, config, manifest=manifest, purpose=purpose
        )
        assignment_path, assignment_sha = retain("assignments", json_bytes(assignment))
        conditions.append(
            dict(
                id=identifier,
                config=config_path,
                config_sha256=config_sha,
                manifest=manifest_path,
                manifest_sha256=manifest_sha,
                assignments=assignment_path,
                assignments_sha256=assignment_sha,
                pair_key=comparison_key(config, manifest_sha),
                scaling_key=comparison_key(config, manifest_sha, scaling=True),
                profile=manifest["profile"],
                document_count=len(lengths),
                source_tokens=sum(d.token_count for d in lengths),
                gpu_workers=config["execution"]["gpu_workers"],
                partitions=config["execution"]["partitions"],
                policy=config["execution"]["partition_policy"],
            )
        )

        if stage_order is not None:
            conditions[-1]["stage"] = row["stage"]

    if not conditions:
        raise ValueError("A campaign needs at least one condition")

    if stage_order is not None:
        if {condition["stage"] for condition in conditions} != set(stage_order):
            raise ValueError("Every declared stage needs at least one condition")

        stages_by_pair = {}
        for condition in conditions:
            stages_by_pair.setdefault(condition["pair_key"], set()).add(
                condition["stage"]
            )

        if any(len(stages) != 1 for stages in stages_by_pair.values()):
            raise ValueError("Matched policy blocks cannot be split across stages")

    if evidence is not None and not any(
        c["policy"] == "estimated_compute" for c in conditions
    ):
        raise ValueError("Cost evidence was supplied without a policy C condition")

    from spark_llm_summarization.experiments.comparisons import validate_comparisons

    comparisons = validate_comparisons(
        spec.get("comparisons", []), conditions, lambda path: json.loads(payloads[path])
    )

    programme = None
    if "run_programme" in spec:
        from spark_llm_summarization.experiments.run_programme import validate_programme

        data = (spec_path.parent / spec["run_programme"]).read_bytes()
        record = json.loads(data)
        validate_programme(
            record,
            conditions,
            comparisons,
            lambda path: json.loads(payloads[path]),
            repetitions=repetitions,
            seed=seed,
        )
        programme = dict(zip(("path", "sha256"), retain("programme", data)))

    for directory in ("src/spark_llm_summarization", "scripts"):
        for path in sorted((ROOT / directory).rglob("*.py")):
            if "__pycache__" not in path.parts:
                payloads["source/" + str(path.relative_to(ROOT))] = path.read_bytes()

    for relative in ("pyproject.toml", "uv.lock", ".python-version"):
        payloads["source/" + relative] = (ROOT / relative).read_bytes()

    commit = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True
    )
    dirty = subprocess.run(
        ["git", "status", "--porcelain"], cwd=ROOT, capture_output=True, text=True
    )

    if calibration:
        del calibration["text_hashes"]

    plan = dict(
        format_version=1,
        created_utc=now(),
        purpose=purpose,
        repetitions=repetitions,
        run_order_seed=seed,
        exclusion_rules=rules,
        calibration=calibration,
        comparisons=comparisons,
        git_commit=commit.stdout.strip() if commit.returncode == 0 else None,
        git_dirty=bool(dirty.stdout.strip()) if dirty.returncode == 0 else None,
        files={name: digest(data) for name, data in sorted(payloads.items())},
        conditions=conditions,
        order=paired_order(
            conditions, repetitions=repetitions, seed=seed, stage_order=stage_order
        ),
    )

    if stage_order is not None:
        plan["stage_order"] = stage_order

    if analysis_plan is not None:
        plan["analysis_plan"] = analysis_plan

    from spark_llm_summarization.experiments.admission_window import (
        HISTORICAL_KIND,
        historical_streaming_reference,
    )

    if historical_baseline is not None or any(
        group["kind"] == HISTORICAL_KIND for group in comparisons
    ):
        if historical_baseline is not None:
            plan["historical_baseline"] = historical_baseline
        historical_streaming_reference(plan, lambda path: json.loads(payloads[path]))

    if programme is not None:
        plan["run_programme"] = programme

    plan["campaign_id"] = fingerprint(
        {key: value for key, value in plan.items() if key != "created_utc"}
    )[:20]
    output.mkdir(parents=True, exist_ok=False)

    for name, data in payloads.items():
        path = output / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)

    write_new(output / "plan.json", plan)
    (output / "plan.sha256").write_text(
        digest((output / "plan.json").read_bytes()) + "\n"
    )

    return plan


def load_campaign(directory):
    directory = Path(directory).resolve()

    if (
        digest((directory / "plan.json").read_bytes())
        != (directory / "plan.sha256").read_text().strip()
    ):
        raise ValueError("Frozen campaign plan changed")

    plan = read_json(directory / "plan.json")
    for name, sha in plan["files"].items():
        if digest((directory / name).read_bytes()) != sha:
            raise ValueError(f"Frozen source/input changed: {name}")

    return plan


@contextmanager
def campaign_lock(directory):
    with (Path(directory) / ".runner.lock").open("a") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("Another runner is using this campaign") from None

        try:
            yield
        finally:
            fcntl.flock(stream, fcntl.LOCK_UN)


def attempts_for(directory, run_id):
    return sorted((Path(directory) / "attempts" / run_id).glob("attempt-*"))


def attempt_state(directory):
    directory = Path(directory)

    if (directory / "exclusion.json").exists():
        return "excluded"

    if not (directory / "status.json").exists():
        return "unfinished"

    status = read_json(directory / "status.json")

    return (
        "interrupted"
        if status.get("interrupted")
        else "success" if status["success"] else "failed"
    )


def run_command(directory, plan, run, attempt, *, python=None):
    directory, attempt = Path(directory).resolve(), Path(attempt).resolve()
    condition = next(c for c in plan["conditions"] if c["id"] == run["condition_id"])

    return [
        str(Path(python or sys.executable).absolute()),
        str(directory / "source/scripts/submit_cluster.py"),
        "--config",
        str(directory / condition["config"]),
        "scripts/run_pipeline.py",
        "--manifest",
        str(directory / condition["manifest"]),
        "--expected-assignments",
        str(directory / condition["assignments"]),
        "--run-purpose",
        plan["purpose"],
        "--output",
        str(attempt / "result"),
    ]


def execute_process(command, *, cwd, env, log):
    process = subprocess.Popen(
        command,
        cwd=cwd,
        env=env,
        stdout=log,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )

    try:
        return process.wait()
    except BaseException:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGTERM)
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait()

        raise


def validate_attempt(directory, plan, condition, attempt):
    """Revalidate accepted outputs, raw measurements and frozen scientific controls.

    Compare re-rendered input JSON by value while preserving its original
    manifest checksum in the acceptance record.
    """
    directory, result = Path(directory), Path(attempt) / "result"
    accepted, metrics, quality = (
        read_json(result / name)
        for name in ("accepted.json", "metrics.json", "quality.json")
    )

    if (
        not accepted["success"]
        or not read_json(result / "analysis-complete.json")["success"]
    ):
        raise ValueError("Pipeline did not accept and analyze all work")

    if (result / "failure.json").exists() or (
        result / "analysis-failure.json"
    ).exists():
        raise ValueError("Pipeline retained a failure marker")

    if (
        accepted["mode"] != plan["purpose"]
        or accepted["manifest_sha256"] != condition["manifest_sha256"]
    ):
        raise ValueError(
            "Accepted run purpose/manifest differs from the frozen condition"
        )

    for actual, expected in (
        ("resolved-config.json", condition["config"]),
        ("assignments.json", condition["assignments"]),
    ):
        if read_json(result / actual) != read_json(directory / expected):
            raise ValueError(f"Run changed frozen controls: {actual}")

    if (
        digest((result / "input-manifest.json").read_bytes())
        != condition["manifest_sha256"]
    ):

        if read_json(result / "input-manifest.json") != read_json(
            directory / condition["manifest"]
        ):
            raise ValueError("Run changed the frozen source manifest")

    if (
        metrics["document_count"],
        metrics["source_tokens"],
        metrics["allocated_gpus"],
    ) != (
        condition["document_count"],
        condition["source_tokens"],
        condition["gpu_workers"],
    ):
        raise ValueError("Run metrics do not describe the required work/resources")

    if (
        not math.isfinite(metrics["complete_job_seconds"])
        or metrics["complete_job_seconds"] <= 0
    ):
        raise ValueError("Invalid complete-job duration")

    if metrics != build_metrics(result):
        raise ValueError(
            "Saved metrics differ from the raw run artifacts; regenerate analysis"
        )

    documents, summaries = saved_quality_inputs(result)

    if quality != score_summaries(documents, summaries):
        raise ValueError(
            "Saved quality measurements differ from accepted summaries; regenerate analysis"
        )

    expected_source = {
        name.removeprefix("source/"): sha
        for name, sha in plan["files"].items()
        if name.startswith("source/src/")
    }
    actual_source = {
        name: sha
        for name, sha in read_json(result / "source-hashes.json").items()
        if name.startswith("src/")
    }

    if actual_source != expected_source:
        raise ValueError("The run did not use the frozen package source")

    if (
        quality["version"] != "0.1.2"
        or len(quality["per_document"]) != condition["document_count"]
    ):
        raise ValueError("Missing or incompatible quality measurements")

    return metrics


def _require_completed_stages(directory, plan, stage, conditions):
    earlier = set(plan["stage_order"][: plan["stage_order"].index(stage)])

    for run in plan["order"]:
        if run["stage"] not in earlier:
            continue

        previous = attempts_for(directory, run["run_id"])
        try:
            if not previous or attempt_state(previous[-1]) != "success":
                raise ValueError("no successful latest attempt")

            validate_attempt(
                directory, plan, conditions[run["condition_id"]], previous[-1]
            )
        except (ValueError, KeyError, OSError, TypeError, ArithmeticError) as exc:
            raise RuntimeError(
                f"Cannot start stage {stage}: earlier run {run['run_id']} is incomplete or invalid: {exc}"
            ) from exc


def run_campaign(
    directory,
    *,
    retry_incomplete=False,
    executor=None,
    max_runs=None,
    through_stage=None,
    run_id=None,
    deferrals=None,
):
    """Execute the frozen order and retain every attempt, stopping after a failure.

    Recheck saved inputs and source before each submission. Explicit retries
    remain outside their original randomized position.
    """
    directory = Path(directory).resolve()
    plan = load_campaign(directory)
    allowed_stages = None

    if (run_id is None) != (deferrals is None):
        raise ValueError("Targeted continuation requires both a run ID and a deferral review")

    if run_id is not None and run_id not in {run["run_id"] for run in plan["order"]}:
        raise ValueError("Unknown continuation run ID")

    if through_stage is not None:
        if through_stage not in plan.get("stage_order", []):
            raise ValueError("--through-stage must name a stage in the frozen campaign")

        allowed_stages = set(
            plan["stage_order"][: plan["stage_order"].index(through_stage) + 1]
        )

    conditions = {condition["id"]: condition for condition in plan["conditions"]}
    executor = executor or execute_process
    launched = 0
    current_stage = None

    with campaign_lock(directory):
        if deferrals is not None:
            from spark_llm_summarization.experiments.analysis import summarize_campaign
            from spark_llm_summarization.experiments.study_remote import (
                deferred_runs,
                read_deferrals,
                require_prior_runs,
            )

            report = summarize_campaign(directory)
            deferred = deferred_runs(plan, report, read_deferrals(deferrals))
            target = next(run for run in plan["order"] if run["run_id"] == run_id)
            require_prior_runs(plan, report, target, deferred)

        for run in plan["order"]:
            if allowed_stages is not None and run["stage"] not in allowed_stages:
                break

            if max_runs is not None and launched >= max_runs:
                break

            if run_id is not None and run["run_id"] != run_id:
                continue

            if plan.get("stage_order") and run["stage"] != current_stage:
                _require_completed_stages(directory, plan, run["stage"], conditions)
                current_stage = run["stage"]

            condition = conditions[run["condition_id"]]
            previous = attempts_for(directory, run["run_id"])
            previous_revalidation_failure = None

            if previous:
                if not retry_incomplete:
                    continue

                if attempt_state(previous[-1]) == "success":
                    try:
                        validate_attempt(directory, plan, condition, previous[-1])
                    except (
                        ValueError, KeyError, OSError, TypeError, ArithmeticError
                    ) as exc:
                        previous_revalidation_failure = dict(
                            attempt=previous[-1].name,
                            error_type=type(exc).__name__,
                            error=str(exc),
                        )
                    else:
                        continue

            load_campaign(directory)
            attempt = (
                directory
                / "attempts"
                / run["run_id"]
                / f"attempt-{len(previous) + 1:04d}"
            )
            attempt.mkdir(parents=True, exist_ok=False)
            command = run_command(directory, plan, run, attempt)
            started = time.monotonic()
            request = dict(
                campaign_id=plan["campaign_id"],
                run=run,
                attempt_number=len(previous) + 1,
                retried_outside_original_order=bool(previous),
                command=command,
                started_utc=now(),
            )

            if deferrals is not None:
                request["continuation"] = dict(
                    review_sha256=digest(Path(deferrals).read_bytes()),
                    deferred_run_ids=sorted(deferred),
                )

            if previous_revalidation_failure is not None:
                request["previous_attempt_revalidation_failure"] = (
                    previous_revalidation_failure
                )

            write_new(attempt / "request.json", request)
            env = os.environ.copy()
            env["PYTHONPATH"] = str(directory / "source/src")
            status = dict(success=False, exit_code=None, error=None)
            interrupted = False
            print(f"START {run['run_id']} attempt={len(previous) + 1}", flush=True)
            try:
                with (attempt / "driver.log").open("x") as log:
                    status["exit_code"] = executor(
                        command, cwd=directory / "source", env=env, log=log
                    )

                if status["exit_code"] != 0:
                    raise RuntimeError(
                        f"Pipeline exited with code {status['exit_code']}"
                    )

                validate_attempt(directory, plan, condition, attempt)
                status["success"] = True
            except (KeyboardInterrupt, SystemExit) as exc:
                status["error"] = type(exc).__name__
                status["interrupted"] = True
                interrupted = True
            except Exception as exc:
                status["error"] = str(exc)
            finally:
                status.update(
                    finished_utc=now(),
                    launcher_elapsed_seconds=time.monotonic() - started,
                )
                write_new(attempt / "status.json", status)

            print(
                f"{'OK' if status['success'] else 'FAILED'} {run['run_id']}", flush=True
            )
            launched += 1

            if interrupted:
                raise KeyboardInterrupt

            if not status["success"]:

                break

    return launched


def exclude_attempt(directory, run_id, number, *, rule, reason):
    directory = Path(directory).resolve()
    plan = load_campaign(directory)

    if rule not in plan["exclusion_rules"] or not reason.strip():
        raise ValueError("Exclusion needs a predeclared rule and a concrete reason")

    if (
        run_id not in {r["run_id"] for r in plan["order"]}
        or type(number) is not int
        or number < 1
    ):
        raise ValueError("Unknown run/attempt")

    with campaign_lock(directory):
        attempt = directory / "attempts" / run_id / f"attempt-{number:04d}"

        if attempt_state(attempt) != "success":
            raise ValueError(
                "Only a completed successful attempt can be excluded; failures are already retained"
            )

        write_new(
            attempt / "exclusion.json",
            dict(rule=rule, reason=reason, excluded_utc=now()),
        )
