"""Freeze fresh measurements from shared specifications or retained controls."""

from dataclasses import replace
from datetime import datetime, timezone
import json
from pathlib import Path, PurePosixPath
import re
import tarfile
import tempfile
import tomllib

from spark_llm_summarization.artifacts import (
    file_sha256,
    json_bytes,
    read_json,
    write_new,
)
from spark_llm_summarization.config import (
    load_config,
    scientific_controls,
    validate_config,
)
from spark_llm_summarization.experiments.admission_window import (
    historical_streaming_reference,
)
from spark_llm_summarization.experiments.catalog import study_settings
from spark_llm_summarization.experiments.run_programme import (
    KIND as RUN_PROGRAMME_KIND,
    compile_programme,
    specification_inputs,
)
from spark_llm_summarization.experiments.bundles import (
    PREFIX,
    create_bundle,
    verify_bundle,
)
from spark_llm_summarization.experiments.runner import freeze_campaign, load_campaign
from spark_llm_summarization.experiments.required_comparisons import required_comparisons
from spark_llm_summarization.measurement.summary_validation import read_requirements


INSTANCE_ID = re.compile(r"[a-zA-Z0-9_-]+")


def load_instances(root, catalog):
    """Read explicitly named prepared instances; never change a selected default."""
    profiles = dict(catalog)
    directory = Path(root) / "results/study-instances"
    for path in sorted(directory.glob("*.json")):
        if path.is_symlink():
            raise ValueError(f"Prepared study record cannot be a symlink: {path}")

        record = read_json(path)
        identifier = path.stem
        if not isinstance(record, dict):
            raise ValueError(f"Invalid prepared study record: {path}")

        preset = record.get("preset")
        if (
            type(record.get("format_version")) is not int
            or record.get("format_version") != 1
            or not INSTANCE_ID.fullmatch(identifier)
            or record.get("id") != identifier
            or identifier in profiles
            or not isinstance(preset, str)
            or preset not in catalog
        ):
            raise ValueError(f"Invalid prepared study record: {path}")

        source = catalog[preset]
        requirements = record.get("requirements", {})
        expected = {
            campaign: f"checks/{campaign}-required-pairs.json"
            for campaign in source.campaigns
        }
        if requirements != expected:
            raise ValueError(
                f"Prepared study has incomplete declared comparisons: {path}"
            )

        profiles[identifier] = replace(
            source,
            id=identifier,
            description=f"Fresh measurements of {preset}",
            directory=identifier,
            local_directory=identifier,
            deferrals=None,
            reproduction=None,
            requirements=requirements,
            prepare_enabled=False,
            preparation_specs={},
        )

    return profiles


def register_instance(root, preset, identifier, requirements):
    """Publish a local instance name after its frozen inputs are installed."""
    if (
        not isinstance(identifier, str)
        or not INSTANCE_ID.fullmatch(identifier)
        or not isinstance(preset, str)
        or not INSTANCE_ID.fullmatch(preset)
    ):
        raise ValueError("Prepared study names must be simple identifiers")

    record = dict(
        format_version=1,
        id=identifier,
        preset=preset,
        requirements=requirements,
    )
    path = Path(root) / "results/study-instances" / f"{identifier}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    write_new(path, record)


def _retained_campaign(root, resolved, campaign, temporary):
    source = resolved.local_study / campaign
    if (source / "plan.json").is_file():
        load_campaign(source)
        return source

    recipe = resolved.profile.reproduction
    if not recipe or campaign not in recipe["campaigns"]:
        raise FileNotFoundError(
            f"Restore the retained frozen {campaign} campaign before preparing "
            f"{resolved.profile.id}; no measurements are generated from example settings"
        )

    archive = root / recipe["campaigns"][campaign]["archive"]
    verify_bundle(archive)
    destination = temporary / campaign
    destination.mkdir()
    with tarfile.open(archive, "r:gz") as stream:
        plan = json.load(stream.extractfile(PREFIX + "plan.json"))
        names = ["plan.json", "plan.sha256", *plan["files"]]
        for name in names:
            relative = PurePosixPath(name)
            if relative.is_absolute() or ".." in relative.parts:
                raise ValueError("Retained campaign contains an unsafe input path")

            target = destination / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(stream.extractfile(PREFIX + name).read())

    load_campaign(destination)
    return destination


def _write_spec(path, specification):
    """Write the existing campaign schema using only TOML scalar tables."""
    scalars, sections = [], []

    def assignment(key, value):
        if not isinstance(value, (str, int, float, bool, list)):
            raise ValueError(f"Unsupported prepared specification value: {key}")

        return f"{json.dumps(key)} = {json.dumps(value, ensure_ascii=False)}"

    for key, value in specification.items():
        if isinstance(value, dict):
            sections.append(f"[{json.dumps(key)}]")
            sections.extend(assignment(name, item) for name, item in value.items())
        elif isinstance(value, list) and value and isinstance(value[0], dict):
            for row in value:
                sections.append(f"[[{json.dumps(key)}]]")
                sections.extend(assignment(name, item) for name, item in row.items())
        else:
            scalars.append(assignment(key, value))

    path.write_text("\n".join([*scalars, "", *sections]) + "\n")


def deployment_config(config: dict, settings: dict[str, str]) -> dict:
    """Rebind deployment paths without exposing scientific controls as overrides."""
    config["spark"]["worker_python"] = settings["WORKER_PYTHON"]
    config["cache"]["model_dir"] = settings.get("MODEL_CACHE", "")

    validate_config(config)

    return config


def preparation_inputs(root: Path, profile) -> tuple[Path, ...]:
    """List shared specification inputs for local prerequisite checks only."""
    paths = set()

    for relative in profile.preparation_specs.values():
        paths.update(specification_inputs(Path(root) / relative))

    return tuple(sorted(paths))


def _prepare_specification(source, destination, staging, settings):
    """Freeze a shared TOML with its original inputs and personal runtime paths."""
    original_bytes = source.read_bytes()
    specification = tomllib.loads(original_bytes.decode())
    staging.mkdir(parents=True)
    if specification.get("kind") == RUN_PROGRAMME_KIND:
        specification, programme = compile_programme(source)
        programme_path = staging / "run-programme.json"
        programme_path.write_bytes(json_bytes(programme))
        specification["run_programme"] = str(programme_path.resolve())

    base = deployment_config(
        load_config(source.parent / specification["base_config"]), settings
    )

    if "compute_cost_model" in specification:
        model = read_json(source.parent / specification["compute_cost_model"])

        if model["controls"]["cache"]["model_dir"] != base["cache"]["model_dir"]:
            raise ValueError(
                "Policy C requires its calibrated cache controls; a changed MODEL_CACHE "
                "needs separately validated compute-cost evidence"
            )

    (staging / "source-spec.toml").write_bytes(original_bytes)
    base_path = staging / "base.json"
    base_path.write_bytes(json_bytes(base))
    specification["base_config"] = str(base_path)

    for field in (
        "calibration_manifest",
        "analysis_plan",
        "historical_baseline",
        "compute_cost_model",
        "compute_cost_screen",
        "run_programme",
    ):
        if field in specification:
            specification[field] = str((source.parent / specification[field]).resolve())

    for condition in specification["conditions"]:
        condition["manifest"] = str((source.parent / condition["manifest"]).resolve())

    spec_path = staging / "campaign.toml"
    _write_spec(spec_path, specification)

    return freeze_campaign(spec_path, destination)


def _prepare_campaign(source, destination, staging, settings):
    original = load_campaign(source)
    specification = tomllib.loads((source / "campaign-spec.toml").read_text())
    conditions = {row["id"]: row for row in original["conditions"]}
    first = original["conditions"][0]
    base = deployment_config(read_json(source / first["config"]), settings)

    staging.mkdir(parents=True)
    base_path = staging / "base.json"
    base_path.write_bytes(json_bytes(base))
    specification["base_config"] = str(base_path)
    for row in specification["conditions"]:
        retained = conditions[row["id"]]
        config = read_json(source / retained["config"])
        row["manifest"] = str(source / retained["manifest"])
        for key in ("gpu_workers", "partitions", "partition_policy", "scheduling_mode"):
            row[key] = config["execution"][key]

        row["chunk_width"] = config["batching"]["chunk_width"]
        if "max_inflight_documents" in row:
            row["max_inflight_documents"] = config["batching"]["max_inflight_documents"]
        row["chunk_source_tokens"] = config["chunking"]["max_source_tokens"]
        row["weight_format"] = config["model"].get("weight_format", "fp16")
        if config["execution"]["partition_policy"] == "estimated_compute" and config[
            "cache"
        ]["model_dir"] != settings.get("MODEL_CACHE", ""):
            raise ValueError(
                "Policy C requires its calibrated cache controls; a changed MODEL_CACHE "
                "needs separately validated compute-cost evidence"
            )

    if original.get("calibration"):
        specification["calibration_manifest"] = str(
            source / original["calibration"]["path"]
        )

    if original.get("analysis_plan"):
        specification["analysis_plan"] = str(source / original["analysis_plan"]["path"])

    if original.get("historical_baseline"):
        specification["historical_baseline"] = str(
            source / original["historical_baseline"]["path"]
        )

    if original.get("run_programme"):
        specification["run_programme"] = str(source / original["run_programme"]["path"])

    if "compute_cost_model" in specification:
        estimated = next(
            row
            for row in original["conditions"]
            if row["policy"] == "estimated_compute"
        )
        evidence = read_json(source / estimated["config"])["compute_cost"]
        for kind in ("model", "screen"):
            path = staging / f"compute-{kind}.json"
            path.write_bytes(json_bytes(evidence[kind]))
            specification[f"compute_cost_{kind}"] = str(path)

    spec_path = staging / "campaign.toml"
    _write_spec(spec_path, specification)
    prepared = freeze_campaign(spec_path, destination)
    for condition in prepared["conditions"]:
        previous = read_json(source / conditions[condition["id"]]["config"])
        current = read_json(destination / condition["config"])
        if scientific_controls(previous) != scientific_controls(current):
            raise ValueError(
                f"Fresh preparation changed scientific controls: {condition['id']}"
            )

    return prepared, original


def prepare_study(root, resolved, settings, requirements=None):
    """Freeze a new run family with shared controls and personal worker paths.

    Only the worker interpreter and model cache location are rebound. Workload
    selections, generation controls and declared comparisons retain their scope.
    Existing attempts are never copied into the new measurement family.
    A CPU freeze does not certify GPU capacity or actual-input preparation.
    """
    root = Path(root).resolve()
    profile = resolved.profile
    settings = study_settings(profile, settings)
    if not profile.prepare_enabled or profile.deferrals:
        raise ValueError(
            "This study has no ready fresh-measurement preset; use a reviewed new specification"
        )

    worker = settings.get("WORKER_PYTHON", "")
    if not worker or not PurePosixPath(worker).is_absolute():
        raise ValueError(
            "Set WORKER_PYTHON to the configured absolute worker interpreter in .env"
        )

    requirements = requirements if requirements is not None else {}
    if profile.preparation_specs:
        if set(profile.preparation_specs) != set(profile.campaigns):
            raise ValueError("Preparation specifications must cover every campaign")

        if requirements:
            raise ValueError(
                "Shared specifications declare comparisons from their frozen plans"
            )
    elif set(requirements) != set(profile.campaigns):
        raise ValueError(
            "Fresh preparation needs declared comparisons for every selected campaign"
        )

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    identifier = f"{profile.id}-{stamp}"
    output = resolved.local_study.parent / identifier
    output.mkdir(parents=True, exist_ok=False)
    checks = output / "checks"
    checks.mkdir()
    declarations = {}
    provenance = {}
    with tempfile.TemporaryDirectory(prefix="preset-", dir=output) as temporary:
        temporary = Path(temporary)
        for campaign in profile.campaigns:
            destination = output / campaign
            staging = output / "control/preparation" / campaign

            if profile.preparation_specs:
                relative_spec = profile.preparation_specs[campaign]
                source = root / relative_spec
                prepared = _prepare_specification(source, destination, staging, settings)
                declared = required_comparisons(
                    prepared, lambda relative: read_json(destination / relative)
                )
                provenance[campaign] = dict(
                    source_specification=relative_spec,
                    source_specification_sha256=file_sha256(staging / "source-spec.toml"),
                    document_counts=sorted(
                        {
                            condition["document_count"]
                            for condition in prepared["conditions"]
                        }
                    ),
                )
            else:
                source = _retained_campaign(root, resolved, campaign, temporary)
                retained = load_campaign(source)
                declared, _ = read_requirements(requirements[campaign], retained)
                prepared, original = _prepare_campaign(
                    source, destination, staging, settings
                )
                provenance[campaign] = dict(
                    source_campaign_id=original["campaign_id"],
                    source_plan_sha256=file_sha256(source / "plan.json"),
                )

            identifiers = {run["run_id"] for run in prepared["order"]}
            if "historical_baseline" in prepared:
                baseline = historical_streaming_reference(
                    prepared, lambda relative: read_json(destination / relative)
                )
                identifiers.add(baseline["reference_output"]["run_id"])

            pairs = declared.get("comparisons", [])
            if not pairs or any(
                len(pair) != 2 or not set(pair) <= identifiers for pair in pairs
            ):
                raise ValueError(
                    "Preset comparison declarations do not cover valid planned run IDs"
                )

            declared["campaign_id"] = prepared["campaign_id"]
            relative = f"checks/{campaign}-required-pairs.json"
            write_new(output / relative, declared)
            read_requirements(output / relative, prepared)
            declarations[campaign] = relative
            provenance[campaign].update(
                campaign_id=prepared["campaign_id"],
                requirements_sha256=file_sha256(output / relative),
                runs=len(prepared["order"]),
            )

    record = dict(
        format_version=1,
        preset=profile.id,
        id=identifier,
        campaigns=provenance,
        personal_overrides=["spark.worker_python", "cache.model_dir"],
    )

    if profile.preparation_specs:
        record["gpu_readiness"] = dict(
            ready=False,
            reason="CPU-frozen inputs only; GPU admission has not been validated.",
            required_checks=["exact-shape GPU capacity", "actual-manifest preparation"],
        )

    write_new(output / "preparation.json", record)
    archives = root / "results/prepared-study-bundles"
    archives.mkdir(parents=True, exist_ok=True)
    archive = archives / f"{identifier}.tar.gz"
    create_bundle(output, archive)
    instance = replace(
        profile,
        id=identifier,
        directory=identifier,
        local_directory=identifier,
        deferrals=None,
        reproduction=None,
        requirements=declarations,
        prepare_enabled=False,
        preparation_specs={},
    )
    return instance, archive
