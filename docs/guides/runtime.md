# Runtime foundation

Use the prepared campaign's frozen configuration and source for host setup.
The [configuration inventory](../../configs/README.md) explains the configuration
roles; the [execution reference](../reference/execution.md) defines request
budgets, placement and model reuse.

## Install

Complete [local installation](install.md) and use its pinned uv/Python versions
on the server hosts as well. Prepare your driver environment through
[server-tool setup](prepare-experiment.md#set-up-server-tools-once).

### Select frozen inputs

First [prepare the study](prepare-experiment.md#prepare-an-existing-preset).
This CPU step does not need model weights or installed GPU environments.
On the server driver, find the selected campaign's `plan.json` and choose the
condition you need to validate. Its `config` entry names a JSON file relative
to that campaign. Set these paths, replacing `CONFIG_SHA256.json` with that
entry's actual filename. Use your configured `STUDY_PYTHON` for `driver_python`,
or `REMOTE_PYTHON` when that setting is empty:

```bash
campaign=/absolute/shared/path/to/INSTANCE_ID/input-shape
run_config="$campaign/inputs/configs/CONFIG_SHA256.json"
frozen_source="$campaign/source"
driver_python=/absolute/path/to/driver-venv/bin/python
export PYTHONPATH="$frozen_source/src"
```

The `input-shape` directory is an example; use the campaign named by your preset.
Use these paths in each host's shell; they must be readable there. The
[saved-input layout](../reference/execution.md#study-identifiers-and-result-storage)
identifies the source and configuration records. Leave frozen inputs unchanged.

### Install the worker environment and model assets

Use Java 21 for Spark. The cluster configuration selects
`/usr/lib/jvm/java-21-openjdk-amd64` explicitly, including on ecetesla4 where the
system default may be newer. No system Python or Java changes are necessary.

The inference extra installs the pinned Linux x86_64 CUDA stack from the frozen
lockfile. The CPU setup alone does not install it or fetch model weights.

On each GPU host, select the frozen paths above and install the worker runtime:

```bash
worker_environment=/absolute/path/to/worker-venv
UV_PROJECT_ENVIRONMENT="$worker_environment" uv sync \
  --project "$frozen_source" --frozen --extra inference --no-install-project
```

Set `worker_environment` to the installed absolute path on that host. Its
`bin/python` must match `spark.worker_python` in `run_config`. Recreate a missing
host-local environment from the frozen lockfile, and do not overwrite one used
by an active job. `--no-install-project` installs dependencies without building
package metadata in frozen source. Direct checks import through `PYTHONPATH`;
Spark receives a fresh source archive at submission. The driver may use its own
environment.

Use storage whose retention covers the campaign. Automatic `/tmp` cleanup can
remove individual dependency files while leaving an apparently installed
environment. Check the host's temporary-file retention rules; `/var/tmp` may
also expire. For a frozen configuration, preserve its executable path with a
symlink to a verified local runtime copy and record the relocation separately
from experiment inputs. Do not change an environment while a job uses it.

Fetch model assets separately on each host, before any timed run:

```bash
"$worker_environment/bin/python" "$frozen_source/scripts/prepare_model.py" \
  --config "$run_config"
```

An empty `cache.model_dir` uses Hugging Face's normal cache location; an explicit
directory is interpreted as its Hub cache. Model checks use only local assets
at the pinned revision. See [data preparation](data-preparation.md) for corpus setup.

## Validate hosts and the existing cluster

Follow the [session checks](run-experiments.md#validate-before-a-session) on a
booked idle pool. Cluster ownership and booking are defined in
[the cluster guide](../cluster.md). The following commands are direct diagnostics
on the named hosts, rather than the normal local study workflow.

On each host, a direct CUDA check (which uses the GPU) is:

```bash
"$worker_environment/bin/python" -m spark_llm_summarization.execution.environment \
  --config "$run_config" --profile gpu --output /tmp/runtime-host.json
```

Add `--model-smoke` to run a short real Qwen generation using the configured
weight format (FP16 by default; [NF4 setup](quantization.md) requires its extra).
Reports include
exact Python/package/Java versions, process/host identity, GPU UUID and CUDA
computation results. Missing packages, version mismatches, driver failures and
model errors fail with a nonzero exit status. Output paths must be new.
The report also records UVM module/device availability: a successful
`nvidia-smi` inventory alone does not establish CUDA readiness. Missing NVIDIA
UVM support needs host-administrator repair before that host can pass validation.

For detailed driver/model diagnostics on ecetesla1, select the frozen paths
above, then run:

```bash
"$driver_python" -m spark_llm_summarization.execution.environment \
  --config "$run_config" --profile driver
"$driver_python" "$frozen_source/scripts/submit_cluster.py" \
  --config "$run_config" scripts/cluster_smoke.py --model-smoke \
  --output /absolute/shared/path/to/new-runtime-cluster.json
```

Omit `--model-smoke` for an allocation/CUDA-only check, which ends with
`SHARED_CLUSTER_SMOKE_OK`. The model variant synchronizes
the selected tasks before GPU checks and again after loading Qwen, then performs
real generation and ends with `SHARED_CLUSTER_MODEL_SMOKE_OK`. It requires
distinct configured hosts/GPUs and records worker environments and failures.
It is a correctness diagnostic, not a performance experiment.

For one or two GPUs, select that condition's frozen `config` entry and use the
direct launcher above. Do not edit a saved JSON configuration to change GPU
count or partition count. A design with different controls needs a separately
prepared campaign.

The allocation smoke creates `p` barrier tasks and checks distinct GPU workers;
ordinary pipeline partitioning uses `K`. See the
[Spark allocation and model-reuse contract](../reference/execution.md#spark-placement-and-model-reuse)
for resource limits and task behavior. A smoke run alone does not establish
persistent reuse across inference tasks; use the
[Spark execution check](spark-execution.md#verification).

Before submission, the launcher checks the driver's runtime and the master's
registered hosts and refuses to submit alongside an active Spark application.
It cannot detect bookings or all non-Spark GPU users. `--dry-run` prints the
command and resolved configuration without connecting or starting Spark.

The study controller also imports inference dependencies in a fresh CPU process
on every idle worker before each job and checks their frozen versions. It checks
the configured Spark worker's loaded JVM against the current Java library. A
system Java update can replace that library while an older worker keeps running;
its next executor launch can then fail with `Failed to exec spawn helper`.

A broken dependency or stale worker JVM leaves the controller in
`waiting_for_worker_runtime`, with the host diagnostics in `pool_wait.hosts`.
It checks again every 30 seconds and resumes after repair, without creating a
failed GPU attempt. These checks do not establish CUDA or model readiness; use
the GPU diagnostics above after rebuilding an environment or refreshing daemons.
Follow the [maintenance procedure](server-controller.md#hourly-maintenance-and-recovery)
before refreshing any Spark service.

Runtime compatibility references: [Spark 4.0.1](https://spark.apache.org/docs/4.0.1/),
[PyTorch 2.6 CUDA builds](https://pytorch.org/get-started/previous-versions/), and
[the pinned Transformers Qwen backend](https://huggingface.co/docs/transformers/v4.51.3/model_doc/qwen2).
