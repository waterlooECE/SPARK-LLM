"""Resolve shared study selections against personal connection settings."""

from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
import re
import subprocess
import tomllib


PERSONAL_SETTINGS = (
    "SERVER",
    "SSH_KEY",
    "REMOTE_CODE",
    "REMOTE_PYTHON",
    "STUDY_PYTHON",
    "WORKER_PYTHON",
    "MODEL_CACHE",
    "REMOTE_STUDIES_ROOT",
    "LOCAL_STUDIES_ROOT",
    "RESULTS_REMOTE",
    "RESULTS_CLEANUP",
    "RESULTS_UPLOAD_MODE",
    "RESULTS_UPLOAD_RESERVE_GIB",
    "RESULTS_UPLOAD_MAX_PENDING_GIB",
    "RESULTS_RAW_RESTORE_MAX_GIB",
    "RESULTS_ACCOUNT_ROOT",
    "RESULTS_ACCOUNT_BUDGET_GIB",
    "RCLONE_CONFIG",
    "REMOTE_STUDY",
    "LOCAL_STUDY",
    "STUDY_CAMPAIGNS",
    "STUDY_DEFERRALS",
    "STUDY_MAX_HOURS",
)
IDENTIFIER = re.compile(r"[a-zA-Z0-9_-]+")
DIRECTORY_NAME = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*")
CONNECTION_FIELDS = {
    "SERVER",
    "SSH_KEY",
    "REMOTE_CODE",
    "REMOTE_PYTHON",
    "STUDY_PYTHON",
    "WORKER_PYTHON",
    "MODEL_CACHE",
    "REMOTE_STUDIES_ROOT",
}


@dataclass(frozen=True)
class StudyProfile:
    """Shared selection metadata, independent of machine-specific paths."""

    id: str
    description: str
    directory: str
    local_directory: str
    campaigns: tuple[str, ...]
    deferrals: str | None = None
    reproduction: dict | None = None
    requirements: dict[str, str] = field(default_factory=dict)
    prepare_enabled: bool = False
    preparation_specs: dict[str, str] = field(default_factory=dict)
    execution_backend: str = "spark_standalone"
    connection: dict[str, str] = field(default_factory=dict)
    experiment_number: int | None = None


@dataclass(frozen=True)
class ResolvedStudy:
    """A shared study with local and server storage paths resolved."""

    profile: StudyProfile
    local_study: Path
    remote_study: str
    deferrals: Path | None


def _relative_path(value: object, label: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{label} must be a nonempty relative path")

    path = PurePosixPath(value)
    if (
        not path.parts
        or path.is_absolute()
        or path.as_posix() != value
        or ".." in path.parts
        or any(not DIRECTORY_NAME.fullmatch(part) for part in path.parts)
    ):
        raise ValueError(f"{label} must stay under its configured root: {value}")

    return value


def _directory(value: object, label: str) -> str:
    name = _relative_path(value, label)
    if len(PurePosixPath(name).parts) != 1:
        raise ValueError(f"{label} must be one directory name: {name}")

    return name


def _reproduction(value: object, campaigns: tuple[str, ...], label: str) -> dict:
    if not isinstance(value, dict):
        raise ValueError(f"{label} must be a table")

    kind = value.get("kind", "principal")
    kinds = {
        "principal",
        "execution_policy",
        "workload_scaling",
        "compute_policy",
        "input_shape",
        "chunk_size",
    }
    if kind not in kinds:
        raise ValueError(f"{label}.kind is not a supported saved analysis")

    if kind != "principal" and len(campaigns) != 1:
        raise ValueError(f"{label} needs exactly one cohort campaign")

    result = {"kind": kind}
    for key in ("evidence", "provenance"):
        result[key] = _relative_path(value.get(key), f"{label}.{key}")

    for key in ("analysis_source", "analysis_archive", "control_archive", "deferrals"):
        if key in value:
            result[key] = _relative_path(value[key], f"{label}.{key}")

    if (
        kind in {"principal", "execution_policy", "workload_scaling"}
        and "analysis_source" not in result
    ):
        raise ValueError(f"{label} needs its retained analysis_source")

    if kind == "compute_policy" and "analysis_archive" not in result:
        raise ValueError(f"{label} needs its retained analysis_archive")

    if kind == "workload_scaling" and "control_archive" not in result:
        raise ValueError(f"{label} needs its retained control_archive")

    if kind == "chunk_size" and "deferrals" not in result:
        raise ValueError(f"{label} needs its verified deferrals review")

    entries = value.get("campaigns")
    if not isinstance(entries, dict) or set(entries) != set(campaigns):
        raise ValueError(f"{label}.campaigns must describe every selected campaign")

    result["campaigns"] = {}
    for campaign, recipe in entries.items():
        if not isinstance(recipe, dict):
            raise ValueError(f"{label}.campaigns.{campaign} must be a table")

        result["campaigns"][campaign] = {
            key: _relative_path(recipe.get(key), f"{label}.{campaign}.{key}")
            for key in ("archive", "requirements")
        }

    return result


def _connection(value: object, label: str) -> dict[str, str]:
    """Require a complete shared server binding without personal identity paths."""
    if value == {}:
        return {}

    if not isinstance(value, dict) or set(value) != CONNECTION_FIELDS:
        raise ValueError(f"{label} must declare every shared connection field")

    if any(not isinstance(item, str) for item in value.values()):
        raise ValueError(f"{label} values must be strings")

    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*", value["SERVER"]):
        raise ValueError(f"{label}.SERVER must be an SSH alias")

    if value["SSH_KEY"]:
        raise ValueError(f"{label} uses the SSH alias's identity, not a shared key path")

    for name in CONNECTION_FIELDS - {"SERVER", "SSH_KEY"}:
        path = PurePosixPath(value[name])
        if not path.is_absolute() or ".." in path.parts:
            raise ValueError(f"{label}.{name} must be an absolute server path")

    return dict(value)


def study_settings(
    profile: StudyProfile | None, settings: dict[str, str]
) -> dict[str, str]:
    """Apply one study's shared server binding without editing personal settings."""
    result = dict(settings)
    if profile is not None:
        result.update(profile.connection)

    return result


def load_catalog(root: str | Path) -> dict[str, StudyProfile]:
    """Load and validate the shared registry from ``configs/studies.toml``."""
    path = Path(root) / "configs/studies.toml"
    with path.open("rb") as stream:
        document = tomllib.load(stream)

    if document.get("format_version") != 1:
        raise ValueError(f"Unsupported study catalog format: {path}")

    entries = document.get("studies")
    if not isinstance(entries, dict) or not entries:
        raise ValueError(f"Study catalog must contain a nonempty studies table: {path}")

    profiles = {}
    for identifier, values in entries.items():
        if not IDENTIFIER.fullmatch(identifier):
            raise ValueError(f"Invalid study identifier: {identifier}")

        if not isinstance(values, dict):
            raise ValueError(f"Study {identifier} must be a table")

        description = values.get("description")
        if not isinstance(description, str) or not description.strip():
            raise ValueError(f"Study {identifier} needs a description")

        directory = _directory(values.get("directory"), f"{identifier}.directory")
        local_directory = _directory(
            values.get("local_directory", directory), f"{identifier}.local_directory"
        )
        campaigns = values.get("campaigns")
        if (
            not isinstance(campaigns, list)
            or not campaigns
            or any(
                not isinstance(name, str) or not IDENTIFIER.fullmatch(name)
                for name in campaigns
            )
            or len(set(campaigns)) != len(campaigns)
        ):
            raise ValueError(f"Study {identifier} needs distinct campaign identifiers")

        deferrals = None
        if "deferrals" in values:
            deferrals = _relative_path(values["deferrals"], f"{identifier}.deferrals")

        reproduction = None
        if "reproduction" in values:
            reproduction = _reproduction(
                values["reproduction"], tuple(campaigns), f"{identifier}.reproduction"
            )

        requirements = values.get("requirements", {})
        if not isinstance(requirements, dict) or not set(requirements) <= set(
            campaigns
        ):
            raise ValueError(f"{identifier}.requirements must name selected campaigns")

        requirements = {
            campaign: _relative_path(path, f"{identifier}.requirements.{campaign}")
            for campaign, path in requirements.items()
        }

        prepare_enabled = values.get("prepare_enabled", False)
        if not isinstance(prepare_enabled, bool):
            raise ValueError(f"{identifier}.prepare_enabled must be a boolean")

        preparation_specs = values.get("preparation_specs", {})
        if not isinstance(preparation_specs, dict) or (
            preparation_specs and set(preparation_specs) != set(campaigns)
        ):
            raise ValueError(
                f"{identifier}.preparation_specs must name every selected campaign"
            )

        preparation_specs = {
            campaign: _relative_path(path, f"{identifier}.preparation_specs.{campaign}")
            for campaign, path in preparation_specs.items()
        }

        if preparation_specs and not prepare_enabled:
            raise ValueError(
                f"{identifier}.preparation_specs requires prepare_enabled = true"
            )

        backend = values.get("execution_backend", "spark_standalone")
        if not isinstance(backend, str) or backend not in {
            "spark_standalone", "gpu_submit"
        }:
            raise ValueError(f"{identifier}.execution_backend is unsupported")

        connection = _connection(
            values.get("connection", {}), f"{identifier}.connection"
        )
        if backend == "gpu_submit" and not connection:
            raise ValueError(f"{identifier} requires its own shared connection")

        if backend == "spark_standalone" and connection:
            raise ValueError(f"{identifier} shared connections require gpu_submit")

        experiment_number = values.get("experiment_number")
        if experiment_number is not None and (
            type(experiment_number) is not int
            or experiment_number < 1
            or len(campaigns) != 1
        ):
            raise ValueError(
                f"{identifier}.experiment_number needs a positive integer and one campaign"
            )

        profiles[identifier] = StudyProfile(
            identifier,
            description,
            directory,
            local_directory,
            tuple(campaigns),
            deferrals,
            reproduction,
            requirements,
            prepare_enabled,
            preparation_specs,
            backend,
            connection,
            experiment_number,
        )

    return profiles


def load_personal_settings(
    root: str | Path, path: str | Path = ".env"
) -> dict[str, str]:
    """Source a trusted personal shell file and return only known settings.

    Existing files may source another file or expand shell variables. Their shell
    behavior is preserved, while unrelated environment values and file output are
    excluded from the returned settings and from error messages.
    """
    root = Path(root).resolve()
    path = Path(path)
    if not path.is_absolute():
        path = root / path

    if not path.is_file():
        raise FileNotFoundError(f"Personal settings not found: {path}. Run make init.")

    shell = """set -euo pipefail
source "$1" >/dev/null
shift
for key in "$@"; do
    printf '%s\\0%s\\0' "$key" "${!key-}"
done
"""
    result = subprocess.run(
        [
            "bash",
            "--noprofile",
            "--norc",
            "-c",
            shell,
            "study-settings",
            str(path),
            *PERSONAL_SETTINGS,
        ],
        cwd=root,
        capture_output=True,
    )
    if result.returncode:
        raise ValueError(f"Could not load personal settings: {path}")

    fields = result.stdout.decode().split("\0")
    if fields[-1] != "" or len(fields) != 2 * len(PERSONAL_SETTINGS) + 1:
        raise ValueError(f"Invalid personal settings output: {path}")

    settings = dict(zip(fields[0:-1:2], fields[1:-1:2]))
    if tuple(settings) != PERSONAL_SETTINGS:
        raise ValueError(f"Invalid personal settings keys: {path}")

    return settings


def resolve_study(
    root: str | Path, profile: StudyProfile, settings: dict[str, str]
) -> ResolvedStudy:
    """Resolve storage roots, accepting the parents of legacy per-study paths."""
    root = Path(root).resolve()
    settings = study_settings(profile, settings)
    remote_root = settings.get("REMOTE_STUDIES_ROOT")
    local_root = settings.get("LOCAL_STUDIES_ROOT")

    if not remote_root and settings.get("REMOTE_STUDY"):
        remote_root = str(PurePosixPath(settings["REMOTE_STUDY"]).parent)

    if not local_root and settings.get("LOCAL_STUDY"):
        local_root = str(Path(settings["LOCAL_STUDY"]).parent)

    if not remote_root or not PurePosixPath(remote_root).is_absolute():
        raise ValueError("Set REMOTE_STUDIES_ROOT to an absolute server directory")

    if not local_root:
        raise ValueError("Set LOCAL_STUDIES_ROOT in your personal settings")

    local_study = Path(local_root).expanduser() / profile.local_directory
    if not local_study.is_absolute():
        local_study = root / local_study

    remote_study = str(PurePosixPath(remote_root) / profile.directory)
    deferrals = local_study / profile.deferrals if profile.deferrals else None

    return ResolvedStudy(profile, local_study, remote_study, deferrals)


def make_fields(root: str | Path, identifier: str) -> str:
    """Return whitespace-delimited Make defaults, with ``-`` for absent fields."""
    profile = load_catalog(root).get(identifier)
    if profile is None or profile.execution_backend != "spark_standalone":
        return "- - - -"

    local_directory = "-"
    if profile.local_directory != profile.directory:
        local_directory = profile.local_directory

    return " ".join(
        (
            profile.directory,
            local_directory,
            ",".join(profile.campaigns),
            profile.deferrals or "-",
        )
    )
