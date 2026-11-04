# Runtime foundation

`configs/default.toml` is the shared configuration contract. It pins the dataset
and model/tokenizer revisions and declares Spark endpoints, worker Python and
Java paths, GPU count (`p`), partitions (`K`), seeds, prompts, generation,
batch/admission limits, cache rules and startup treatment. Copy this complete
configuration to change run controls; missing required values fail validation.
`K=12`, batch width one and two admitted documents are initial settings to
calibrate before measurements. The merge token budget is an input cap, not proof
of a safe recursive merge graph. The [document workflow](document-workflow.md)
constructs and validates the graph against the configured request budgets.

The launcher, worker initialization and summarization pipeline validate these
settings. A smoke run alone does not establish persistent model reuse across
tasks; the Spark execution check covers that behavior.

## Install

Use uv 0.12.16 (the lockfile was generated with this version). If it is absent,
bootstrap it without changing system packages:

```bash
python3 -m venv /tmp/spark-llm-uv-bootstrap
/tmp/spark-llm-uv-bootstrap/bin/python -m pip install uv==0.12.16
export PATH="/tmp/spark-llm-uv-bootstrap/bin:$PATH"
```

Use Java 21 for Spark. The cluster configuration selects
`/usr/lib/jvm/java-21-openjdk-amd64` explicitly, including on ecetesla4 where the
system default may be newer. No system Python or Java changes are necessary.

From the repository root, install the lightweight driver/development environment:

```bash
make setup
.venv/bin/python -m spark_llm_summarization.execution.environment --profile config
make test
./scripts/submit_cluster.sh --dry-run
```

`.python-version` selects Python 3.12.14. `uv.lock` pins transitive dependencies
and distribution hashes. `--frozen` installs the saved resolution. The inference
extra selects PyTorch 2.6.0+cu124 on Linux x86_64 from PyTorch's CUDA 12.4 index;
other platforms are suitable for CPU-side development, not cluster validation.
The default sync does not install Torch or download model weights.

On **each** GPU host, from the same source snapshot, install the worker runtime:

```bash
worker_environment=/absolute/path/to/worker-venv
UV_PROJECT_ENVIRONMENT="$worker_environment" uv sync --frozen --extra inference
```

Set `worker_environment` to the installed absolute path on that host. Its
`bin/python` must match `spark.worker_python` in your local configuration. The
environment is host-local and can disappear
after maintenance; recreate it from the lockfile when absent. Do not overwrite
an environment while another job uses it. Save the source snapshot/configuration
used for setup. The driver may use its own `.venv`; executor code is shipped in
a fresh source archive at submission.

Fetch model assets separately on each host, before any timed run:

```bash
"$worker_environment/bin/python" scripts/prepare_model.py --config configs/local.toml
```

An empty `cache.model_dir` uses Hugging Face's normal cache location; an explicit
directory is interpreted as its Hub cache. Model checks use only local assets
at the pinned revision. See [data preparation](data-preparation.md) for corpus setup.

## Validate hosts and the existing cluster

Book/release the shared cluster through the existing coordination process in
[cluster.md](../cluster.md). This repository's commands do not start masters/workers
or change drivers. The cluster owner restores the existing services when absent,
using the configured worker environment and Java 21. Do not start a second pool.

On each host, a direct CUDA check (which uses the GPU) is:

```bash
"$worker_environment/bin/python" -m spark_llm_summarization.execution.environment \
  --config configs/local.toml --profile gpu --output /tmp/runtime-host.json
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

For the configured study, run the normal smoke check from your local checkout:

```bash
./scripts/study smoke af
```

This uses the personal connection settings and submits GPU work. Book an idle
pool first. For detailed driver/model diagnostics on ecetesla1, use:

```bash
.venv/bin/python -m spark_llm_summarization.execution.environment --config configs/local.toml --profile driver
./scripts/submit_cluster.sh --config configs/local.toml
./scripts/submit_cluster.sh --config configs/local.toml scripts/cluster_smoke.py --model-smoke --output /tmp/runtime-cluster.json
```

The CUDA smoke ends with `SHARED_CLUSTER_SMOKE_OK`. The model variant synchronizes
the selected tasks before GPU checks and again after loading Qwen, then performs
real generation and ends with `SHARED_CLUSTER_MODEL_SMOKE_OK`. It requires
distinct configured hosts/GPUs and records worker environments and failures.
It is a correctness diagnostic, not a performance experiment.

For one or two GPUs, copy the TOML and change only `execution.gpu_workers`;
leave `execution.partitions` unchanged. Submit with:

```bash
./scripts/submit_cluster.sh --config /absolute/path/run.toml
```

The launcher requests one GPU and one CPU core per executor/task, limits total
executor cores to `p`, enables Python-worker reuse, disables speculative duplicate
tasks and dynamic allocation, and fixes CPU-library thread limits. Spark chooses
the participating hosts. The smoke checks that exactly `p` distinct configured
GPU workers execute its barrier tasks. Ordinary pipeline partitioning uses `K`;
the allocation smoke deliberately creates only `p` tasks.

Before submission, the launcher checks the driver's runtime and the master's
registered hosts and refuses to submit alongside an active Spark application.
It cannot detect bookings or all non-Spark GPU users. `--dry-run` prints the
command and resolved configuration without connecting or starting Spark.

Runtime compatibility references: [Spark 4.0.1](https://spark.apache.org/docs/4.0.1/),
[PyTorch 2.6 CUDA builds](https://pytorch.org/get-started/previous-versions/), and
[the pinned Transformers Qwen backend](https://huggingface.co/docs/transformers/v4.51.3/model_doc/qwen2).
