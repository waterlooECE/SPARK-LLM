# Integration checks

For a CPU-only check against an authenticated cloud account, use
[the synthetic backup check](../../docs/guides/server-controller.md#test-locally-first).
It uses no SSH or GPU, uploads only test fixtures, and leaves test files in a
dedicated cloud folder.
The [background queue check](../../docs/guides/server-controller.md#upload-between-sequential-experiments-in-the-background)
uses three small synthetic checkpoints with the same restrictions.
The [raw cleanup and restart check](../../docs/guides/server-controller.md#test-raw-cleanup-with-real-cloud-storage)
uses the actual cloud uploader and restoration path with synthetic CPU results.
It also checks process restart, full audit and report analysis without repeating
the synthetic executions.

## Host and distributed checks

These checks use real pinned dataset/tokenizer assets, a GPU, or the shared Spark
cluster. Keep inputs small and repeatable; measured campaigns belong outside
this directory.

Run host checks directly with the appropriate environment. Submit distributed
checks through the existing launcher, using the local configuration described in
the [README](../../README.md):

```bash
./scripts/submit_cluster.sh --config configs/local.toml \
  tests/integration/check_spark_execution.py \
  --config configs/local.toml --manifest /absolute/path/to/calibration.json \
  --output /absolute/shared/path/to/results/new-execution-check
```

Checks must fail on incorrect results, release resources they create and print a
clear success marker. See the [testing guide](../../docs/guides/testing.md) for
host and distributed procedures. Keep benchmark loops out of correctness checks.
