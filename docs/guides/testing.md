# Testing workflow

Choose checks based on the behavior you changed. Run commands from the repository
root after completing the [README setup](../../README.md).

## Local unit tests

Use these for record validation, exact token boundaries, partition assignments,
ordered merge graphs, batching controls, measurement calculations and campaign
bookkeeping without GPUs or model downloads:

```bash
.venv/bin/python -m unittest discover -s tests/unit -v
```

To run one test module:

```bash
.venv/bin/python -m unittest discover -s tests/unit -p 'test_batching.py' -v
```

Shared sample records belong in `tests/fixtures/`. The unit suite also checks
that Spark's source ZIP imports without an installed project package and that
frozen campaigns retain and validate their nested source tree.

## Host integration checks

These scripts use real pinned assets without distributed Spark execution:

- `tests/integration/check_data_preparation.py` checks upstream record mapping and
  lossless Qwen tokenization on CPU. Follow the [data guide](data-preparation.md)
  for input, download and output arguments.
- `tests/integration/check_document_workflow.py` checks complete documents,
  recursive merges, GPU model persistence and capacity on a calibration manifest.
  Follow the [workflow guide](document-workflow.md).

Run their `--help` commands with the repository Python for required arguments.
Use the inference environment for GPU checks and an idle authorized GPU.

## Shared-cluster integration checks

Use these when correctness depends on Spark allocation, package distribution or
model reuse across tasks. The existing cluster must already be running; follow
[cluster setup](../cluster.md) and [runtime validation](runtime.md).

The basic GPU smoke command is:

```bash
./scripts/submit_cluster.sh --config configs/local.toml
```

For both placement policies and persistent models across Spark stages, use
`tests/integration/check_spark_execution.py` with a calibration manifest as
shown in the [Spark execution guide](spark-execution.md). It requires more
partitions than workers and verifies exact partition membership and model reuse.

Integration checks must use small repeatable inputs, fail on incorrect results
and release Spark and temporary state when finished. Keep benchmark loops out
of correctness checks.

## Complete runs

Validate a small complete pipeline before measured campaigns: pinned inputs,
source chunks, summaries, ordered merges, written outputs and completeness checks.
Use both execution policies when changing shared execution or model code.

Run measured campaigns with frozen workload definitions and configuration on an
idle authorized cluster. Follow the [experiment guide](../experiments.md) and
[calibration guide](calibration.md). Correctness and synthetic capacity checks
are not performance measurements.
