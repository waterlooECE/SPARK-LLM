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
| `RESULTS_REMOTE` | Optional authorized rclone destination for per-run backups; use `gdrive:results` for the project's Google Drive folder, or leave empty to disable uploads |
| `RESULTS_CLEANUP` | Empty disables cleanup. `archives` removes verified controller gzip copies. Server-hosted `raw` also removes covered raw files and original per-run driver archives, with automatic restoration for audits and analysis. See the [cleanup guide](server-controller.md#reclaim-raw-results-after-verified-backup). |
| `RESULTS_UPLOAD_MODE` | Empty or `sync` stops on upload errors. Server-hosted `deferred` retains failed uploads and retries between jobs; `background` overlaps a durable upload worker with jobs and needs contention checks. See [upload recovery](server-controller.md#continue-during-cloud-outages). |
| `RESULTS_UPLOAD_RESERVE_GIB` | Minimum available-space reserve before a new job; default 2 GiB. An account budget, when configured, also limits available space. |
| `RESULTS_UPLOAD_MAX_PENDING_GIB` | Pending compressed-archive threshold before another job in background mode; default 1 GiB. |
| `RESULTS_RAW_RESTORE_MAX_GIB` | Estimated temporary restoration-space limit for raw cleanup; default 4 GiB. |
| `RESULTS_ACCOUNT_ROOT` | Optional account directory whose allocated disk usage is measured, including files outside the study; set together with its budget when filesystem free space does not reflect an NFS quota. |
| `RESULTS_ACCOUNT_BUDGET_GIB` | Conservative account-storage ceiling below the account's quota. This is an explicit operational budget, not a discovered quota. Set it with `RESULTS_ACCOUNT_ROOT` on the controller host. |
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

Use a new specification for additional measurements. The example below compares
equal-count placement (A) with token-balanced placement (B) on **250 complete
reports**, using three GPUs and batch width four. It has two conditions and three
timing repetitions, so it schedules six jobs. This is a separate comparison from
the team's fixed 500-report studies.

Run the commands from the repository root after [local installation](install.md).
Choose a new name in place of `my-placement` if that name already exists.

### 1. Create a separate configuration

Create a new directory and copy the base configuration and analysis protocol:

```bash
mkdir configs/experiments/my-placement
cp configs/default.toml configs/experiments/my-placement/base.toml
cp configs/experiments/large/analysis.json configs/experiments/my-placement/analysis.json
```

Edit these copies, keeping the original files and frozen campaigns unchanged.
In `analysis.json`, describe the new question and its fixed controls. The example
keeps complete-job time as its primary endpoint and uses the existing A/B timing
and output-preservation rules.

### 2. Choose the workload and document count

A workload manifest lists the actual documents. The runner gets the document
count from that list; there is no condition-level `documents = 250` setting.
Do not change a manifest's count or remove records by hand.

If you want an existing workload, select its manifest in
[the workload inventory](../../configs/workloads/reduced-500/README.md) and skip
the selection commands below. For example, `natural-500.json` supplies 500
reports. Point both example conditions at that file in Step 3.

For a new count, first obtain a corpus index using the same dataset and tokenizer
as the experiment. Reuse a matching saved index if available and replace
`--index` in the selection command below with its path. Otherwise create one
locally with this CPU command, which permits data and tokenizer downloads:

```bash
.venv/bin/python scripts/prepare_data.py index \
  --config configs/experiments/my-placement/base.toml \
  --output data/processed/my-placement-index.json --download
```

Select 250 reports, excluding the existing 24-report calibration set:

```bash
.venv/bin/python scripts/prepare_data.py natural \
  --index data/processed/my-placement-index.json \
  --calibration configs/workloads/af/calibration-source-guard.json \
  --documents 250 --seed 845601 \
  --output configs/experiments/my-placement/natural-250.json
```

This example uses the pinned default model and tokenizer. If you choose a
different tokenizer, set its model/revision in `base.toml` before indexing and
create matching calibration and evaluation manifests through the
[development selection procedure](data-preparation.md#create-development-candidates).
The existing calibration file cannot be used with a different tokenizer identity.

Replace `--documents 250` with the intended count and choose a new output name.
Read the printed statistics and check that the size is feasible. The seed controls
document selection; it is separate from the run-order seed in Step 3. All A/B
conditions must use the same ordered manifest. This command makes a new natural
sample, rather than a nested prefix of the existing 500-report workload.

For low/moderate/high variability profiles, follow
[development workload selection](data-preparation.md#create-development-candidates).
Its `select --documents N` command produces those profiles and a separate
`calibration.json`; use that calibration file in the new specification.
For workload-size or weak-scaling comparisons, follow the
[workload-family guide](workload-sizes.md): independently sampled sizes do not
establish the required matching or nesting.

### 3. Define the conditions and settings

Save this as `configs/experiments/my-placement/campaign.toml`:

```toml
format_version = 1
base_config = "base.toml"
analysis_plan = "analysis.json"
purpose = "benchmark"
repetitions = 3
run_order_seed = 845602
calibration_manifest = "../../workloads/af/calibration-source-guard.json"

[exclusion_rules]
external_workload = "Documented unrelated resource activity; retain evidence and reason."

[[conditions]]
id = "natural-a-p3-b4"
manifest = "natural-250.json"
partition_policy = "equal_count"
gpu_workers = 3
partitions = 12
chunk_source_tokens = 2048
chunk_width = 4
scheduling_mode = "document_owned"
weight_format = "fp16"

[[conditions]]
id = "natural-b-p3-b4"
manifest = "natural-250.json"
partition_policy = "token_balanced"
gpu_workers = 3
partitions = 12
chunk_source_tokens = 2048
chunk_width = 4
scheduling_mode = "document_owned"
weight_format = "fp16"
```

Only the placement policy changes between these two conditions. The runner
declares matched A/B output comparisons automatically. For batching interaction,
partition-count, workload-size or other comparison groups, use the declarations
in the [closest current specification](../../configs/experiments/large/README.md)
and the [specification contract](../reference/execution.md#campaign-specifications).
Update condition IDs and comparison references together.

| What you want to change | Where to set it |
|---|---|
| Document count or workload profile | Select a workload manifest, then set each condition's `manifest`. For the existing natural 500-report input, use `../../workloads/reduced-500/natural-500.json`. |
| GPU count | `gpu_workers` in each condition. |
| Spark partition count | `partitions` in each condition. |
| Maximum chunks per GPU inference call | `chunk_width` in each condition. |
| Source-token limit per chunk | `chunk_source_tokens` in each condition. |
| Timing repetitions and run order | Top-level `repetitions` and `run_order_seed`; benchmarks require at least three repetitions. |
| Model and generation controls | The copied `base.toml`, under `[model]` and `[generation]`. Use matching tokenizer manifests and calibration records after a tokenizer change. |
| Server accounts, storage and cache paths | Personal `.env`, following [configuration precedence](../../configs/README.md#where-to-change-a-setting). |

Keep controls fixed except for the variables declared in the question. Changing
width or chunk length needs compatible capacity checks; changing model or
tokenizer also needs matching assets and input identities. Policy C needs its
own compatible calibration and screen, as described in the
[compute-cost guide](compute-cost.md).

### 4. Register the new preset

Add this entry to `configs/studies.toml`, leaving existing entries intact:

```toml
[studies.my-placement]
prepare_enabled = true
description = "A/B placement on 250 natural reports at width four"
directory = "my-placement"
campaigns = ["placement"]

[studies.my-placement.preparation_specs]
placement = "configs/experiments/my-placement/campaign.toml"
```

The preset points to your new specification. Editing another configuration file
has no effect unless this specification references it. Relative paths in
`campaign.toml` resolve from its own directory.

### 5. Freeze and inspect locally

With your [personal settings](#1-set-personal-settings) configured, run:

```bash
./scripts/study doctor my-placement --workflow prepare
./scripts/study prepare my-placement --local-only
```

`--local-only` freezes and registers the study without SSH, server installation
or GPU work. Run the printed `plan` command using the new instance identifier.
For this example, confirm two 250-report conditions, six jobs, three matched A/B
output pairs, and the intended settings. Local preparation does not establish
GPU readiness.

Review the question, required comparisons and analysis procedure before execution.
A changed design outside a specialist reviewer's supported matrix needs an
appropriate analysis procedure; renaming the preset does not supply one.

### 6. Install and run when resources are available

Complete [server-tool setup](#set-up-server-tools-once) using your own idle
tooling environment. Prepare an installed instance by running without
`--local-only`:

```bash
./scripts/study prepare my-placement
```

This creates a fresh instance. Use its printed identifier for subsequent commands
and inspect its plan again. Follow [run and monitor](run-experiments.md) to book
the GPU pool, check capacity and actual-input preparation, then start execution.
For automatic execution and cloud backups without a connected laptop, follow
the [server-controller guide](server-controller.md).

Keep the agreed campaigns on their existing frozen inputs and run order.
Further scientific changes require another fresh instance.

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
