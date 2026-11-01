# Document-owned Spark execution

The pipeline now connects a pinned workload manifest to verified source tokens,
saved partition assignments, native Spark tasks, persistent Qwen inference, fixed
ordered merges, and one accepted final summary per input document.

## Placement and process lifetime

Equal-count placement sorts IDs, applies a fixed seeded shuffle, then distributes
documents round-robin across `K` partitions. Token balancing sorts by descending
source-token length, breaks ties by document ID, and greedily assigns to the
least-loaded partition, breaking load ties by partition ID. Each document is
assigned once. Both paths process each partition's documents in the common
input-manifest order.

Policy C (`estimated_compute`) uses frozen scalar chunk/merge cost estimates with
the same native Spark dispatch. It requires a compatible positive held-out screen;
see the [compute-cost guide](compute-cost.md) for its configuration and validation.

Integer partition keys and an explicit `partitionBy(K, ...)` preserve the saved
mapping. Execution checks each task's actual partition ID and document
multiplicities before inference. Spark chooses the GPU worker; partition IDs are
not GPU ownership. Empty partitions still return records and require no document
inference.

The worker pool first verifies exactly `p` distinct configured GPU allocations.
Ordinary Python tasks then initialize one process-owned model per GPU and apply
the configured warm-up rule. Warm mode uses a fixed short synthetic input for
`startup.warmup_calls`; cold mode skips those calls. Warm-up measurements are
saved separately from required document work. Python-worker reuse is enabled,
and subsequent shuffle/inference stages must retain the initialized host, PID,
GPU UUID and model-instance ID, with model-load count one. A mismatch fails.

Submissions use one CPU core and GPU per executor/task, fixed CPU-library thread
limits and a total executor-core limit of `p`. Speculation, dynamic allocation
and automatic task/stage retries are disabled for this controlled path. Unexpected
attempts, changed graphs, missing/duplicate outputs or missing required calls
cannot produce an accepted run. Chunk requests use [tensor batching](tensor-batching.md); merges retain width one.

## Run

On the configured driver, with the pinned data/model caches and existing shared
cluster available:

```bash
uv sync --frozen --extra data --extra evaluation
./scripts/submit_cluster.sh --config configs/local-two-gpu.toml \
  scripts/run_pipeline.py \
  --manifest /absolute/path/to/workload.json \
  --output /absolute/path/to/new-run-directory
```

The launcher passes its configuration to the pipeline automatically. Set
`--config` once, before the entry point. Choose the placement policy in
`execution.partition_policy`. The driver tokenizes selected source text during
manifest verification and reuses those tokens within the job; it does not use
saved lengths as a substitute for processing the current inputs.

The output directory must be new. It contains the resolved configuration, input
manifest, assignments, plans, worker allocation/initialization evidence,
per-partition results/calls, and final summaries in manifest order. `accepted.json`
is written after complete-work validation and final-summary output. Exceptions
produce `failure.json` and a nonzero exit; the Spark context is stopped in either
case, releasing the application's model processes.

To change worker count while preserving strong-scaling inputs, keep the same
manifest, `K`, seed, policy and inference controls, change only
`execution.gpu_workers`, and verify the previous run's assignments after timed
recomputation:

```bash
./scripts/submit_cluster.sh --config /absolute/path/to/one-gpu.toml \
  scripts/run_pipeline.py \
  --manifest /absolute/path/to/the-same-workload.json \
  --expected-assignments /absolute/path/to/previous-run/assignments.json \
  --output /absolute/path/to/new-one-gpu-run
```

Saved assignments are checked against current IDs, source-token counts, `K`,
policy and seed. Worker count is independent of the saved layout.
Use `--assignments` only for correctness replay; it skips placement computation
and does not measure the full partitioning cost. Calibration and benchmark modes
reject that option before preparing inputs or starting Spark.

## Verification

Local unit tests cover seeded length-independent placement, deterministic token
balancing, empty partitions, assignment replay, membership/completeness rejection,
and process/model identity checks:

```bash
.venv/bin/python -m unittest discover -s tests/unit -v
```

The integration check runs both policies in one Spark application on unchanged
calibration reports, with `K > p`. It verifies native membership and one accepted
summary per report, then checks that each GPU used the same model process across
successive tasks and both policy stages:

```bash
./scripts/submit_cluster.sh --config configs/local-two-gpu.toml \
  tests/integration/check_spark_execution.py \
  --config configs/local-two-gpu.toml \
  --manifest /absolute/path/to/small-calibration-manifest.json \
  --output /absolute/path/to/new-check-directory
```

These are correctness runs. [Instrumentation and quality checks](instrumentation.md)
record complete-job timing, raw dependency/GPU/Spark traces and ROUGE-L. The paired
experiment runner is documented in [experiment runner](experiment-runner.md). Native scheduling/resource
semantics follow the [Spark 4.0.1 configuration reference](https://spark.apache.org/docs/4.0.1/configuration.html).
