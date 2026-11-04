# Run the document-owned Spark pipeline

Use the [run procedure](run-experiments.md) for prepared studies.
The commands below run one pipeline job or integration check directly on the
configured driver. Detailed placement and process-lifetime rules are in the
[execution reference](../reference/execution.md#spark-placement-and-model-reuse).

## Run

Complete [runtime setup](runtime.md) and the
[session preflights](run-experiments.md#validate-before-a-session), then run on
the configured driver:

```bash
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
per-partition results/calls, and final summaries in manifest order. Acceptance
and failure records follow the
[acceptance contract](../reference/measurements.md#timing-and-acceptance).
The Spark context is stopped on success or failure, releasing the application's
model processes.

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

These are correctness runs; use [instrumentation](instrumentation.md) to inspect
their evidence. The paired experiment runner is documented in
[experiment runner](experiment-runner.md). Native scheduling/resource
semantics follow the [Spark 4.0.1 configuration reference](https://spark.apache.org/docs/4.0.1/configuration.html).
