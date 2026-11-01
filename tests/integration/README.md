# Integration checks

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
