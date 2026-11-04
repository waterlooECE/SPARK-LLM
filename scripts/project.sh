#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
command=${1:?Command required}
settings=${2:-.env}
campaign=${3:-principal}
stage=${4:-length-scaling}
spec=${5:-}
study=${6:-}
study_directory=${7:-}
study_local_directory=${8:-$study_directory}
study_campaigns=${9:-}
study_deferrals=${10:-}
max_hours=${11:-}

if [[ ! -f "$settings" ]]; then
    printf 'Run make init and edit %s first.\n' "$settings" >&2
    exit 1
fi
source "$settings"

# Preserve legacy study files until callers select a shared study explicitly.
if [[ -n "$study" || -z "${REMOTE_STUDY:-}" ]]; then
    if [[ -z "$study_directory" || -z "$study_campaigns" ]]; then
        printf 'Unknown or incomplete study: %s. See configs/studies.toml.\n' "${study:-principal}" >&2
        exit 1
    fi

    remote_studies_root=${REMOTE_STUDIES_ROOT:-}
    local_studies_root=${LOCAL_STUDIES_ROOT:-}

    if [[ -z "$remote_studies_root" && -n "${REMOTE_STUDY:-}" ]]; then
        remote_studies_root=$(dirname -- "$REMOTE_STUDY")
    fi

    if [[ -z "$local_studies_root" && -n "${LOCAL_STUDY:-}" ]]; then
        local_studies_root=$(dirname -- "$LOCAL_STUDY")
    fi

    : "${remote_studies_root:?Set REMOTE_STUDIES_ROOT in your personal settings}"

    : "${local_studies_root:?Set LOCAL_STUDIES_ROOT in your personal settings}"

    REMOTE_STUDY="$remote_studies_root/$study_directory"
    LOCAL_STUDY="$local_studies_root/$study_local_directory"
    STUDY_CAMPAIGNS="$study_campaigns"
    STUDY_DEFERRALS="$study_deferrals"

    if [[ -n "$STUDY_DEFERRALS" && "$STUDY_DEFERRALS" != /* ]]; then
        STUDY_DEFERRALS="$LOCAL_STUDY/$STUDY_DEFERRALS"
    fi

    STUDY_MAX_HOURS="$max_hours"
elif [[ -n "$max_hours" ]]; then
    STUDY_MAX_HOURS="$max_hours"
fi

: "${REMOTE_STUDY:?Select a shared study with STUDY=name}"

: "${LOCAL_STUDY:?Set LOCAL_STUDIES_ROOT in your personal settings}"

[[ "$LOCAL_STUDY" = /* ]] || LOCAL_STUDY="$ROOT/$LOCAL_STUDY"
[[ "$campaign" =~ ^[a-zA-Z0-9_-]+$ ]] || { printf 'Invalid campaign name.\n' >&2; exit 1; }
python="$ROOT/.venv/bin/python"
archive="$LOCAL_STUDY/bundles/study.tar.gz"
evidence="$LOCAL_STUDY/evidence"
local_campaign="$evidence/$campaign"
ssh_options=(-o ConnectTimeout=10)
if [[ -n "${SSH_KEY:-}" ]]; then
    ssh_options+=(-i "$SSH_KEY" -o IdentitiesOnly=yes)
else
    ssh_options+=(-o IdentitiesOnly=no)
fi

# Quote each argument for the remote login shell.
remote() {
    : "${SERVER:?Set SERVER in .env}"
    if [[ "$SERVER" == *your-wat-id* ]]; then
        printf 'Set your server account in %s.\n' "$settings" >&2
        exit 1
    fi
    local invocation
    printf -v invocation '%q ' "$@"
    ssh "${ssh_options[@]}" -o BatchMode=yes "$SERVER" "$invocation"
}

# Refuse mutations while this study's checkpoint controller is running.
require_stopped() {
    local check_status='
import fcntl, json, sys
from pathlib import Path
root = Path(sys.argv[1])
lock = root / "control/workflow.lock"
if lock.is_file():
    with lock.open("r") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit("The study workflow is running. Leave it in control; use status.")
path = root / "status.json"
if path.exists() and json.loads(path.read_text()).get("state") == "running":
    raise SystemExit("The study controller is running. Leave it in control; use make status.")
'
    "$python" -c "$check_status" "$LOCAL_STUDY"
    remote python3 -c "$check_status" "$REMOTE_STUDY"
}

# Keep tooling deployments outside retained studies and frozen campaign source.
check_deployment() {
    : "${REMOTE_CODE:?Set REMOTE_CODE in .env}"
    remote python3 -c '
import sys
from pathlib import Path
code, study = map(Path, sys.argv[1:])
if not code.is_absolute() or not study.is_absolute():
    raise SystemExit("Server paths must be absolute.")
code, study = code.resolve(), study.resolve()
if code == study or study in code.parents or code in study.parents:
    raise SystemExit("REMOTE_CODE must be a separate tooling checkout, outside REMOTE_STUDY.")
if any((parent / "plan.json").is_file() for parent in (code, *code.parents)):
    raise SystemExit("Refusing to deploy into a frozen campaign.")
' "$REMOTE_CODE" "$REMOTE_STUDY"
}

# Publish a pointer without replacing a regular file or directory.
pointer() {
    local target=$1 destination=$2
    if [[ -e "$destination" && ! -L "$destination" ]]; then
        printf 'Expected a link or new path: %s\n' "$destination" >&2
        exit 1
    fi
    ln -sfn "$target" "$destination"
}

# Publish the latest completed output while retaining earlier versions.
latest() {
    local output=$1
    pointer "$(basename "$output")" "$(dirname "$output")/latest"
}

case "$command" in
    connect)
        : "${SERVER:?Set SERVER in .env}"
        exec ssh "${ssh_options[@]}" "$SERVER"
        ;;
    deploy)
        check_deployment
        remote mkdir -p "$REMOTE_CODE"
        printf -v transport '%q ' ssh "${ssh_options[@]}" -o BatchMode=yes
        rsync -az --exclude='__pycache__/' --exclude='*.pyc' --exclude='*.egg-info/' \
            --exclude='local*.toml' --exclude='local*.json' -e "$transport" \
            src scripts configs tests pyproject.toml uv.lock .python-version \
            "$SERVER:$REMOTE_CODE/"
        ;;
    remote-setup)
        check_deployment
        require_stopped
        remote env UV_PROJECT_ENVIRONMENT="$(dirname "$(dirname "$REMOTE_PYTHON")")" \
            uv sync --project "$REMOTE_CODE" --frozen --extra data --extra evaluation
        ;;
    status)
        remote python3 -c '
import json, sys
from pathlib import Path
study = Path(sys.argv[1])
status = study / "status.json"
if status.exists():
    print(json.dumps(json.loads(status.read_text()), indent=2))
else:
    for campaign in sorted(study.glob("*/plan.json")):
        report = campaign.parent / "reports/summary.json"
        if report.exists():
            state = json.loads(report.read_text())["run_states"]
        else:
            state = "no completed-run report yet"

        print(campaign.parent.name, state)
' "$REMOTE_STUDY"
        if [[ -f "$LOCAL_STUDY/status.json" ]]; then
            "$python" -c 'import json, sys; print(json.dumps(json.load(open(sys.argv[1])), indent=2))' \
                "$LOCAL_STUDY/status.json"
        fi
        ;;
    smoke)
        require_stopped
        config=$(remote python3 -c '
import json, sys
from pathlib import Path
root = Path(sys.argv[1])
plan = json.loads((root / "plan.json").read_text())
condition = next(row for row in plan["conditions"] if row["gpu_workers"] == 3)
print(root / condition["config"])
' "$REMOTE_STUDY/$campaign")
        remote env PYTHONPATH="$REMOTE_STUDY/$campaign/source/src" \
            "$REMOTE_PYTHON" "$REMOTE_STUDY/$campaign/source/scripts/submit_cluster.py" \
            --config "$config" scripts/cluster_smoke.py --model-smoke \
            --output "$REMOTE_STUDY/checks/model-smoke-$(date -u +%Y%m%dT%H%M%SZ)-$$.json"
        ;;
    freeze)
        require_stopped
        [[ "$spec" = /* ]] || { printf 'SPEC must be an absolute path on the server.\n' >&2; exit 1; }
        remote env PYTHONPATH="$REMOTE_CODE/src" \
            "$REMOTE_PYTHON" "$REMOTE_CODE/scripts/run_experiments.py" freeze \
            --spec "$spec" --output "$REMOTE_STUDY/$campaign"
        ;;
    install)
        require_stopped
        [[ -f "$spec" && -f "$spec.sha256" ]] || { printf 'Prepared study bundle and checksum are required.\n' >&2; exit 1; }
        "$python" scripts/bundle_results.py verify "$spec"
        remote_archive="$REMOTE_STUDY-install.tar.gz"
        remote python3 -c '
import sys
from pathlib import Path
study, archive = map(Path, sys.argv[1:])
if study.exists() or archive.exists():
    raise SystemExit("Prepared study destination already exists; no files were replaced.")
study.parent.mkdir(parents=True, exist_ok=True)
' "$REMOTE_STUDY" "$remote_archive"
        for suffix in '' .sha256; do
            scp "${ssh_options[@]}" -o BatchMode=yes "$spec$suffix" "$SERVER:$remote_archive$suffix"
        done
        remote "$REMOTE_PYTHON" "$REMOTE_CODE/scripts/bundle_results.py" extract \
            "$remote_archive" --output "$REMOTE_STUDY"
        ;;
    run)
        require_stopped
        arguments=()
        if [[ "$campaign" = principal ]]; then
            arguments+=(--through-stage "$stage")
        fi
        remote env PYTHONPATH="$REMOTE_STUDY/$campaign/source/src" \
            "${STUDY_PYTHON:-$REMOTE_PYTHON}" "$REMOTE_STUDY/$campaign/source/scripts/run_experiments.py" \
            run "$REMOTE_STUDY/$campaign" "${arguments[@]}"
        ;;
    run-all|preview-all)
        arguments=(--local-study "$LOCAL_STUDY" --remote-study "$REMOTE_STUDY"
            --server "$SERVER" --remote-python "${STUDY_PYTHON:-$REMOTE_PYTHON}")

        if [[ -n "${SSH_KEY:-}" ]]; then
            arguments+=(--ssh-key "$SSH_KEY")
        fi

        if [[ -n "${STUDY_CAMPAIGNS:-}" ]]; then
            read -r -a selected_campaigns <<< "$STUDY_CAMPAIGNS"
            arguments+=(--campaigns "${selected_campaigns[@]}")
        fi

        if [[ -n "${STUDY_DEFERRALS:-}" ]]; then
            arguments+=(--deferrals "$STUDY_DEFERRALS")
        fi

        if [[ -n "${STUDY_MAX_HOURS:-}" ]]; then
            arguments+=(--max-hours "$STUDY_MAX_HOURS")
        fi

        if [[ "$command" = preview-all ]]; then
            arguments+=(--preview)
        else
            require_stopped
            arguments+=(--background)
        fi

        "$python" scripts/run_study.py "${arguments[@]}"
        ;;
    collect)
        require_stopped
        tag="$(date -u +%Y%m%dT%H%M%SZ)-$$"
        mkdir -p "$LOCAL_STUDY/bundles" "$LOCAL_STUDY/snapshots"
        remote_archive="$REMOTE_STUDY-$tag.tar.gz"
        archive="$LOCAL_STUDY/bundles/$tag.tar.gz"
        evidence="$LOCAL_STUDY/snapshots/$tag"
        remote "$REMOTE_PYTHON" "$REMOTE_CODE/scripts/bundle_results.py" create \
            --source "$REMOTE_STUDY" --output "$remote_archive"
        for suffix in '' .sha256; do
            scp "${ssh_options[@]}" -o BatchMode=yes "$SERVER:$remote_archive$suffix" "$archive$suffix.part"
            mv "$archive$suffix.part" "$archive$suffix"
        done
        "$python" scripts/bundle_results.py verify "$archive"
        "$python" scripts/bundle_results.py extract "$archive" --output "$evidence"
        "$python" scripts/bundle_results.py verify "$archive" --directory "$evidence"
        "$python" -c '
import sys
from spark_llm_summarization.experiments.study import seed_local_campaigns
for name in seed_local_campaigns(sys.argv[1], sys.argv[2]):
    print("Prepared local campaign:", name)
' "$LOCAL_STUDY" "$evidence"
        pointer "$tag.tar.gz" "$LOCAL_STUDY/bundles/study.tar.gz"
        pointer "$tag.tar.gz.sha256" "$LOCAL_STUDY/bundles/study.tar.gz.sha256"
        pointer "snapshots/$tag" "$LOCAL_STUDY/evidence"
        ;;
    verify)
        "$python" scripts/bundle_results.py verify "$archive" --directory "$evidence"
        ;;
    charts|reproduce-charts)
        "$python" scripts/bundle_results.py verify "$archive" --directory "$evidence"
        output="$LOCAL_STUDY/analysis/$campaign/$(date -u +%Y%m%dT%H%M%SZ)-$$"
        mkdir -p "$(dirname "$output")"
        if [[ "$command" = charts ]]; then
            "$python" scripts/export_results.py --campaign "$local_campaign" --output "$output"
        else
            previous="$LOCAL_STUDY/analysis/$campaign/latest"
            [[ -d "$previous/source" ]] || { printf 'Run make charts first.\n' >&2; exit 1; }
            previous=$(cd "$previous" && pwd -P)
            source_export="$previous/source"
            env UV_PROJECT_ENVIRONMENT="$LOCAL_STUDY/environments/analysis" \
                PYTHONPATH="$source_export/src" uv run --project "$source_export" --frozen \
                --extra data --extra evaluation --extra analysis python \
                "$source_export/scripts/export_results.py" --campaign "$local_campaign" --output "$output"
            "$python" -c '
import hashlib, json, sys
from pathlib import Path
before, after = map(Path, sys.argv[1:])
hashes = json.loads((before / "provenance.json").read_text())["output_files"]
selected = [name for name in hashes if name.startswith(("tables/", "figures/")) or name == "plot-data.json"]
for name in selected:
    if hashlib.sha256((after / name).read_bytes()).hexdigest() != hashes[name]:
        raise SystemExit("Reproduced output differs: " + name)
print("Reproduced tables, plots and plot data match their saved hashes.")
' "$previous" "$output"
        fi
        latest "$output"
        printf 'Figures and tables: %s\n' "$output"
        ;;
    report)
        arguments=()
        for name in principal natural; do
            export_dir="$LOCAL_STUDY/analysis/$name/latest"
            if [[ -d "$export_dir" ]]; then
                arguments+=(--export "$name=$export_dir")
            fi
        done
        output="$LOCAL_STUDY/reports/$(date -u +%Y%m%dT%H%M%SZ)-$$"
        mkdir -p "$(dirname "$output")"
        "$python" scripts/build_report.py "${arguments[@]}" --output "$output"
        latest "$output"
        ;;
    *)
        printf 'Unknown command: %s\n' "$command" >&2
        exit 1
        ;;
esac
