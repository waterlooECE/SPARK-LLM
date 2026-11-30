"""Compile experiment definitions into one schedule with shared physical runs."""

from collections import Counter
from copy import deepcopy
from pathlib import Path
import re
import tomllib

from spark_llm_summarization.artifacts import digest, fingerprint, read_json
from spark_llm_summarization.config import (
    CONDITION_FIELDS,
    condition_config,
    load_config,
    scientific_controls,
)


KIND = "shared_run_programme"
IDENTIFIER = re.compile(r"[a-z][a-z0-9_-]{0,63}")
INPUT_FIELDS = (
    "base_config",
    "calibration_manifest",
    "analysis_plan",
    "historical_baseline",
    "compute_cost_model",
    "compute_cost_screen",
)
SOURCE_FIELDS = {
    "format_version",
    "purpose",
    "repetitions",
    "run_order_seed",
    "exclusion_rules",
    "conditions",
    "comparisons",
    *INPUT_FIELDS,
}


def specification_inputs(source: Path) -> set[Path]:
    """Find the existing specification prerequisites without preparing or running."""
    source = Path(source).resolve()
    paths = {source}
    if not source.is_file():
        return paths

    document = tomllib.loads(source.read_text())
    if document.get("kind") == KIND:
        for relative in document["sources"].values():
            member = (source.parent / relative).resolve()
            if member == source or (
                member.is_file() and "sources" in tomllib.loads(member.read_text())
            ):
                raise ValueError(
                    "Run programmes must reference ordinary campaign specifications"
                )

            paths.update(specification_inputs(member))
        return paths

    paths.update(
        (source.parent / document[field]).resolve()
        for field in INPUT_FIELDS
        if field in document
    )
    paths.update(
        (source.parent / condition["manifest"]).resolve()
        for condition in document.get("conditions", [])
    )
    return paths


def _programme_definition(text):
    document = tomllib.loads(text)
    if (
        set(document)
        != {
            "format_version",
            "kind",
            "repetitions",
            "run_order_seed",
            "sources",
            "experiments",
        }
        or document["format_version"] != 1
        or document["kind"] != KIND
    ):
        raise ValueError("Unsupported shared run programme")

    if type(document["repetitions"]) is not int or document["repetitions"] < 3:
        raise ValueError("Shared benchmarks require at least three timing repetitions")

    if type(document["run_order_seed"]) is not int:
        raise ValueError("Declare an integer shared run-order seed")

    sources = document["sources"]
    if (
        not isinstance(sources, dict)
        or not sources
        or any(
            not IDENTIFIER.fullmatch(name) or not isinstance(path, str) or not path
            for name, path in sources.items()
        )
    ):
        raise ValueError("Declare named source specifications for the run programme")

    return document


def _experiment_scopes(definitions, sources, bindings):
    scopes, identifiers, numbers, covered = [], set(), set(), set()
    indexed = {
        (row["source"], row["source_condition"]): row["condition_id"]
        for row in bindings
    }
    for definition in definitions:
        required = {"id", "number", "title", "source"}
        if (
            not isinstance(definition, dict)
            or set(definition) - required - {"conditions", "comparisons"}
            or not required <= set(definition)
        ):
            raise ValueError(
                "Each experiment needs a number, title, source and condition references"
            )

        name, number = definition["id"], definition["number"]
        if (
            not isinstance(name, str)
            or not IDENTIFIER.fullmatch(name)
            or name in identifiers
        ):
            raise ValueError("Experiment IDs must be distinct lowercase labels")

        if type(number) is not int or number < 1 or number in numbers:
            raise ValueError("Experiment numbers must be distinct positive integers")

        if not isinstance(definition["title"], str) or not definition["title"].strip():
            raise ValueError("An experiment needs a nonempty title")

        source = definition["source"]
        if (
            not isinstance(source, str)
            or source not in sources
            or ("conditions" in definition) == ("comparisons" in definition)
        ):
            raise ValueError(
                "Select source conditions or source comparisons for each experiment"
            )

        specification = sources[source]
        comparisons = {
            group["id"]: group for group in specification.get("comparisons", [])
        }
        groups = definition.get("comparisons", [])
        if (
            not isinstance(groups, list)
            or any(not isinstance(group, str) for group in groups)
            or groups
            and (
                len(groups) != len(set(groups))
                or any(group not in comparisons for group in groups)
            )
        ):
            raise ValueError("Experiment references an unknown or repeated comparison")

        members = definition.get("conditions")
        if members is None:
            members = list(
                dict.fromkeys(
                    condition
                    for group in groups
                    for condition in comparisons[group]["conditions"]
                )
            )
        if (
            not isinstance(members, list)
            or not members
            or any(not isinstance(member, str) for member in members)
            or len(members) != len(set(members))
            or any((source, member) not in indexed for member in members)
        ):
            raise ValueError(
                "Experiment references missing or repeated source conditions"
            )

        covered.update((source, member) for member in members)
        identifiers.add(name)
        numbers.add(number)
        scopes.append(
            dict(
                id=name,
                number=number,
                title=definition["title"],
                source=source,
                conditions=[indexed[source, member] for member in members],
                comparisons=[f"{source}-{group}" for group in groups],
            )
        )

    if not scopes or covered != set(indexed):
        raise ValueError("Every source condition must belong to a declared experiment")

    return scopes


def compile_programme(source: Path) -> tuple[dict, dict]:
    """Deduplicate exact resolved configurations and manifest bytes before freezing.

    Existing results are never imported. Each source condition maps to one
    canonical condition; its three timing repetitions remain distinct runs.
    """
    source = Path(source).resolve()
    text = source.read_bytes().decode()
    programme = _programme_definition(text)
    compiled, captures, sources, bindings = None, {}, {}, []
    canonical, identities, groups = [], {}, []

    for name, relative in programme["sources"].items():
        path = (source.parent / relative).resolve()
        original = path.read_bytes().decode()
        specification = tomllib.loads(original)
        if (
            set(specification) - SOURCE_FIELDS
            or not {
                "base_config",
                "calibration_manifest",
                "analysis_plan",
                "conditions",
                "exclusion_rules",
            }
            <= set(specification)
            or specification.get("format_version") != 1
            or specification.get("purpose") != "benchmark"
            or any(
                field in specification
                for field in ("stage_order", "run_programme", "sources")
            )
        ):
            raise ValueError("Combine only fresh, unstaged benchmark specifications")

        if specification.get("repetitions") != programme["repetitions"]:
            raise ValueError("Shared sources must use the same timing repetition count")

        if (
            not isinstance(specification["conditions"], list)
            or not specification["conditions"]
        ):
            raise ValueError("Each source experiment needs at least one condition")

        base = load_config(path.parent / specification["base_config"])
        controls = dict(
            purpose=specification["purpose"],
            repetitions=specification["repetitions"],
            exclusion_rules=specification["exclusion_rules"],
        )
        paths = {
            field: str((path.parent / specification[field]).resolve())
            for field in INPUT_FIELDS
            if field in specification
        }
        evidence = {
            key: read_json(paths[f"compute_cost_{key}"])
            for key in ("model", "screen")
            if f"compute_cost_{key}" in paths
        }
        if bool(evidence) and set(evidence) != {"model", "screen"}:
            raise ValueError("Declare both compute-cost evidence files")

        if compiled is None:
            compiled = dict(
                format_version=1,
                **controls,
                run_order_seed=programme["run_order_seed"],
                **paths,
            )
        else:
            if any(compiled[field] != value for field, value in controls.items()):
                raise ValueError("Shared sources change common benchmark controls")

            for field in ("base_config", "calibration_manifest", "analysis_plan"):
                if field not in paths or read_json_or_toml(
                    paths[field]
                ) != read_json_or_toml(compiled[field]):
                    raise ValueError(f"Shared sources change {field}")

            for field in ("compute_cost_model", "compute_cost_screen"):
                if field in paths:
                    if field in compiled and read_json(paths[field]) != read_json(
                        compiled[field]
                    ):
                        raise ValueError("Shared sources change compute-cost evidence")
                    compiled[field] = paths[field]

        captures[name] = dict(
            specification=original,
            sha256=digest(original.encode()),
            base_config=base,
            evidence_sha256={
                key: fingerprint(value) for key, value in evidence.items()
            },
        )
        sources[name] = specification
        mapped, source_identities = {}, set()
        for row in specification["conditions"]:
            if set(row) - CONDITION_FIELDS or "stage" in row:
                raise ValueError("Unsupported shared condition controls")

            identifier = row.get("id")
            if (
                not isinstance(identifier, str)
                or not IDENTIFIER.fullmatch(identifier)
                or identifier in mapped
            ):
                raise ValueError(
                    "Source condition IDs must be distinct lowercase labels"
                )

            config = condition_config(base, row, evidence=evidence or None)
            manifest = (path.parent / row["manifest"]).resolve()
            manifest_sha = digest(manifest.read_bytes())
            identity = fingerprint(dict(config=config, manifest_sha256=manifest_sha))
            if identity in source_identities:
                raise ValueError(
                    "Duplicate scientific condition within one source experiment"
                )
            source_identities.add(identity)
            if identity not in identities:
                label = f"{name}-{identifier}"
                if not IDENTIFIER.fullmatch(label):
                    raise ValueError(
                        "Shared condition name exceeds the supported length"
                    )
                identities[identity] = label
                canonical.append(dict(row, id=label, manifest=str(manifest)))

            mapped[identifier] = identities[identity]
            bindings.append(
                dict(
                    source=name,
                    source_condition=identifier,
                    condition_id=mapped[identifier],
                    manifest_sha256=manifest_sha,
                    controls_sha256=fingerprint(scientific_controls(config)),
                )
            )

        for comparison in specification.get("comparisons", []):
            group = deepcopy(comparison)
            group["id"] = f"{name}-{group['id']}"
            group["conditions"] = [mapped[member] for member in group["conditions"]]
            groups.append(group)

    compiled["conditions"] = canonical
    compiled["comparisons"] = groups
    record = dict(
        format_version=1,
        kind=KIND,
        specification=text,
        sha256=digest(text.encode()),
        sources=captures,
        bindings=bindings,
        experiments=_experiment_scopes(programme["experiments"], sources, bindings),
        source_conditions=len(bindings),
        unique_conditions=len(canonical),
        planned_runs=len(canonical) * programme["repetitions"],
        reused_runs=(len(bindings) - len(canonical)) * programme["repetitions"],
    )
    return compiled, record


def read_json_or_toml(path):
    path = Path(path)
    return load_config(path) if path.suffix == ".toml" else read_json(path)


def validate_programme(record, conditions, comparisons, read, *, repetitions, seed):
    """Check that every declared source slot refers to its exact executable inputs."""
    programme = _programme_definition(record["specification"])
    if (
        record.get("format_version") != 1
        or record.get("kind") != KIND
        or digest(record["specification"].encode()) != record.get("sha256")
    ):
        raise ValueError("Invalid shared run programme provenance")

    if (
        repetitions != programme["repetitions"]
        or seed != programme["run_order_seed"]
        or set(record["sources"]) != set(programme["sources"])
    ):
        raise ValueError("Shared programme differs from its frozen schedule")

    by_id = {condition["id"]: condition for condition in conditions}
    sources, observed, expected_groups = {}, set(), []
    for name in programme["sources"]:
        capture = record["sources"][name]
        if digest(capture["specification"].encode()) != capture["sha256"]:
            raise ValueError("Source experiment specification checksum differs")
        sources[name] = tomllib.loads(capture["specification"])

    for binding in record["bindings"]:
        source, original = binding["source"], binding["source_condition"]
        cell = source, original
        members = {
            condition["id"]: condition for condition in sources[source]["conditions"]
        }
        if (
            cell in observed
            or original not in members
            or binding["condition_id"] not in by_id
        ):
            raise ValueError("Invalid or duplicate source-to-run binding")
        observed.add(cell)
        condition = by_id[binding["condition_id"]]
        actual = read(condition["config"])
        evidence = actual.get("compute_cost")
        expected = condition_config(
            record["sources"][source]["base_config"],
            members[original],
            evidence=evidence,
        )
        if (
            scientific_controls(actual) != scientific_controls(expected)
            or fingerprint(scientific_controls(actual)) != binding["controls_sha256"]
            or condition["manifest_sha256"] != binding["manifest_sha256"]
        ):
            raise ValueError(
                "A shared run changes its source configuration or manifest"
            )
        if (
            expected["execution"]["partition_policy"] == "estimated_compute"
            and {key: fingerprint(value) for key, value in (evidence or {}).items()}
            != record["sources"][source]["evidence_sha256"]
        ):
            raise ValueError("Shared policy C changed its calibration evidence")

    expected_cells = {
        (name, row["id"])
        for name, source in sources.items()
        for row in source["conditions"]
    }
    if observed != expected_cells or {
        row["condition_id"] for row in record["bindings"]
    } != set(by_id):
        raise ValueError("Shared schedule omits source or executable conditions")

    indexed = {
        (row["source"], row["source_condition"]): row["condition_id"]
        for row in record["bindings"]
    }
    for name, source in sources.items():
        for original in source.get("comparisons", []):
            group = deepcopy(original)
            group["id"] = f"{name}-{group['id']}"
            group["conditions"] = [
                indexed[name, member] for member in group["conditions"]
            ]
            expected_groups.append(group)
    if comparisons != expected_groups or record["experiments"] != _experiment_scopes(
        programme["experiments"], sources, record["bindings"]
    ):
        raise ValueError("Shared schedule changes a declared experiment comparison")

    expected_counts = dict(
        source_conditions=len(observed),
        unique_conditions=len(conditions),
        planned_runs=len(conditions) * repetitions,
        reused_runs=(len(observed) - len(conditions)) * repetitions,
    )
    if any(record.get(key) != value for key, value in expected_counts.items()):
        raise ValueError("Shared programme counts differ from its executable schedule")


def experiment_summaries(record, rows):
    """Describe views of shared observations without adding timing repetitions."""
    membership = Counter(
        condition
        for group in record["experiments"]
        for condition in group["conditions"]
    )
    summaries = []
    for experiment in record["experiments"]:
        selected = [
            row for row in rows if row["condition_id"] in experiment["conditions"]
        ]
        summaries.append(
            dict(
                **experiment,
                planned_runs=len(selected),
                completed_runs=sum(row["state"] == "success" for row in selected),
                run_ids=[row["run_id"] for row in selected],
                shared_run_ids=[
                    row["run_id"]
                    for row in selected
                    if membership[row["condition_id"]] > 1
                ],
                states=dict(Counter(row["state"] for row in selected)),
            )
        )
    return summaries
