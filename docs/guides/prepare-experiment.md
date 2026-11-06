# Prepare a separate experiment

Start with the [local environment](install.md), a server account and a current
preset from the [study catalog](reproducing-experiments.md#choose-an-experiment).
This procedure freezes the implementation and installs a separate study instance.

## Set up server tools once

Run these commands from your local repository root. You need `ssh`, `scp` and
`rsync`, and a connection through the Waterloo campus network or VPN.

### 1. Set personal settings

Create the ignored personal settings file, then edit `.env` with your account
and paths:

```bash
make init
```

Use one `.env` for all studies.

| Setting | Enter |
|---|---|
| `SERVER` | Your account on `ecetesla1.uwaterloo.ca` |
| `SSH_KEY` | Replace `your_key` with your private-key filename; set `SSH_KEY=""` to use your usual SSH setup |
| `REMOTE_CODE` | Your server directory for command-line tools, separate from studies |
| `REMOTE_PYTHON` | Driver Python, normally `REMOTE_CODE/.venv/bin/python` |
| `STUDY_PYTHON` | Optional different driver Python for frozen runs; leave empty to use `REMOTE_PYTHON` |
| `REMOTE_STUDIES_ROOT` | An absolute server directory for your studies |
| `LOCAL_STUDIES_ROOT` | Your local directory for prepared and collected studies |
| `WORKER_PYTHON` | Absolute host-local worker Python path for fresh measurements |
| `MODEL_CACHE` | Optional model Hub cache directory; leave empty to use the default cache location |
| `RESULTS_REMOTE` | Optional authorized rclone destination for per-run backups, such as `mega:SPARK-LLM`; leave empty to disable uploads |
| `RESULTS_CLEANUP` | Empty disables cleanup. `archives` removes verified controller gzip copies. Server-hosted `raw` also removes covered raw files and original per-run driver archives, with automatic restoration for audits and analysis. See the [cleanup guide](server-controller.md#reclaim-raw-results-after-verified-backup). |
| `RESULTS_UPLOAD_MODE` | Empty or `sync` waits for uploads; opt-in `background` uses a durable worker with server-hosted control. Validate resource contention before measured use. |
| `RESULTS_UPLOAD_RESERVE_GIB` | Minimum filesystem free-space reserve before a new job in background mode; default 2 GiB. |
| `RESULTS_UPLOAD_MAX_PENDING_GIB` | Pending compressed-archive threshold before another job in background mode; default 1 GiB. |
| `RESULTS_RAW_RESTORE_MAX_GIB` | Estimated temporary restoration-space limit for raw cleanup; default 4 GiB. |
| `RCLONE_CONFIG` | Optional private rclone configuration path on the controller host; leave empty for normal discovery. Credentials stay outside the repository and bundles. |

Keep experiment choices in tracked specifications and the
[registry](../../configs/studies.toml); see the [configuration inventory](../../configs/README.md).
Use your own local and server storage roots, with a tooling directory outside
the study directories. Do not point fresh work at another person's instance.

### 2. Check the connection

Select a preset, for example `large-shared`, and connect:

```bash
./scripts/study connect large-shared
```

While connected, check that uv 0.12.16 is available. The first step in
[local installation](install.md#install-once-per-checkout) can install uv without
a project checkout. Make it available on the server account's noninteractive
SSH `PATH` as well. Install Python with `uv python install 3.12.14` if needed,
then type `exit` to return locally.

### 3. Install server tools

With your tooling environment idle, run:

```bash
./scripts/study deploy large-shared
./scripts/study remote-setup large-shared
```

Deployment uses `rsync` to copy your local tools to `REMOTE_CODE` on `ecetesla1`.
Remote setup installs the pinned driver dependencies. A separate server Git clone or
pull is unnecessary. Use your own tooling directory and leave environments
used by active jobs unchanged.

Prepare the instance below before installing worker dependencies. Spark
submission ships its frozen Python source to workers automatically.

## Prepare an existing preset

### 1. Select a preset

Choose a current preset from the [study catalog](reproducing-experiments.md#choose-an-experiment).
The commands below use `large-shared`. The
[configuration matrix](../proposal/experiment-plan.md#experiment-configurations)
defines its workloads, controls and counts.

### 2. Check preparation inputs

Run the local doctor check for your selected preset:

```bash
./scripts/study doctor large-shared --workflow prepare
```

This checks files and personal worker paths. It does not establish server,
model-cache or GPU readiness.

### 3. Freeze and install the study

```bash
./scripts/study prepare large-shared
```

Use [study selection](reproducing-experiments.md#select-a-prepared-or-existing-study)
to select the printed instance, then run its printed `plan` command to inspect
the frozen order. The [storage reference](../reference/execution.md#study-identifiers-and-result-storage)
locates its local and server records.

### 4. Check the frozen plan

Check the manifests, condition controls and required output pairs against the
[configuration matrix and campaign counts](../proposal/experiment-plan.md#experiment-configurations).
Inspect the saved records using the
[identifier and storage reference](../reference/execution.md#study-identifiers-and-result-storage).

Prepare the [worker environments and model assets](runtime.md#select-frozen-inputs),
then the driver's [dataset/tokenizer cache](data-preparation.md#cache-inputs-for-a-prepared-study).
The preparation receipt records `gpu_readiness.ready=false`; the separate
[session preflights](run-experiments.md#validate-before-a-session) are required
before execution.

## Change a configuration before preparing

For a separate experimental design, keep the original specification and its
evidence unchanged:

1. Copy the closest current specification to a new directory under
   `configs/experiments/`, at the same depth as `large/`. Keep its analysis
   protocol available there, or update `analysis_plan` to the intended protocol.
   Check every relative path after copying.

2. Change condition fields in the new specification when they have a supported
   override, such as `partitions`, `chunk_width` or `chunk_source_tokens`. For
   controls supplied by the base configuration, copy the full base into the new
   directory, point `base_config` at that copy and edit the relevant field there.
   Keep scientific settings and their declared fixed controls together for review.

3. Update the conditions and comparison declarations for the question being
   tested. Shared conditions need one definition, even when several comparison
   groups use them. Follow the [specification contract](../reference/execution.md#campaign-specifications)
   and the relevant specialist procedure for calibration or new workloads.

4. Add a distinct preset to `configs/studies.toml`, with `prepare_enabled = true`
   and a `preparation_specs` entry for every selected campaign. For example:

   ```toml
   [studies.my-input-shape]
   prepare_enabled = true
   description = "Describe the question and selected workload"
   directory = "my-input-shape"
   campaigns = ["input-shape"]

   [studies.my-input-shape.preparation_specs]
   input-shape = "configs/experiments/my-input-shape/campaign.toml"
   ```

5. Check and prepare the new preset:

   ```bash
   ./scripts/study doctor my-input-shape --workflow prepare
   ./scripts/study prepare my-input-shape
   ```

   Inspect the resulting controls and counts before proceeding. A design outside
   a specialist reviewer's supported matrix also needs an appropriate analysis
   procedure; changing the preset name does not supply one.

Follow the [configuration controls](../../configs/README.md#where-to-change-a-setting)
for personal path rebinding and policy C compatibility. Prepare a new instance
to measure the changed design; existing frozen campaigns keep their saved inputs.

## Share a prepared instance

Two people should normally prepare their own instances under their own roots.
To continue the same instance in another checkout, provide its verified result
bundle and checksum, the matching local registration file, and the preset entry
used to interpret that registration. Check the instance ID and campaign-bound
required-pair paths against `preparation.json` and the frozen plans before
copying the registration into the receiving checkout's ignored instance directory.

The receiving `LOCAL_STUDIES_ROOT` must contain that instance directory. To
continue an existing server study, the configured server root must address its
agreed existing location, with the required access. A different personal server
root does not copy or move the study. Coordinate who controls a shared instance;
using the same preset does not assign ownership or establish that another
computer is idle.

Continue with [run and monitor experiments](run-experiments.md) after the handoff
is complete.
