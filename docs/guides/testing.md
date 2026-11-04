# Testing reference

Follow [develop and test](development.md) for the local change procedure and
routine lint/unit commands. This page describes what the checks cover and when
real assets or the shared cluster are needed. Complete [local setup](install.md)
and run commands from the repository root unless a procedure names a host.

## Local unit tests

Use these for record validation, exact token boundaries, partition assignments,
ordered merge graphs, batching controls, measurement calculations and campaign
bookkeeping without GPUs or model downloads.

Shared sample records belong in `tests/fixtures/`. The unit suite also checks
that Spark's source ZIP imports without an installed project package and that
frozen campaigns retain and validate their nested source tree.

Offline summary checks cover duplicate or missing records, changed output
hashes, paired content compatibility and invalid metric values. They also check
active-run rejection, input preservation and separate output publication. See
[offline summary comparison](instrumentation.md#offline-summary-comparison) for
the command and generated artifacts.

Execution-policy checks reject changed controls or graphs, missing physical
stages and reordered regrouping. They retain native shuffle stages and unknown
counters, and check that incomplete pairs cannot supply a measured contrast.

## Continuous integration

The [CPU unit workflow](../../.github/workflows/unit-tests.yml) runs on pull
requests and pushes to `main`. It can also be started manually in GitHub Actions.
On Ubuntu, it runs `make setup`, `make lint` and `make test` using the same
[local environment](install.md#install-once-per-checkout).

The suite uses fixtures with model and dataset access disabled. It needs no GPU,
server credentials or personal `.env`. Real-model and cluster checks remain
separate integration checks.

## CPU admission screen

Run the source-graph mechanism check without Spark or model assets:

```bash
.venv/bin/python scripts/check_admission.py \
  --output results/admission-screen.json
```

Add `--campaign /path/to/completed/verified/campaign` to replay the first accepted
run's graph and document order for each document-owned condition. The option can
be repeated for separate stopped copies. Replay uses placeholder payloads and
preserves the saved graph; it does not evaluate generated text or predict time.

Inspect dispatch order and physical batch membership, not only admission events.
The [execution reference](../reference/execution.md#cpu-admission-screen) explains
the screen's semantics and limits. A changed CPU trace is a mechanism check,
not a GPU speedup or capacity result.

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

Use the runtime guide's [smoke procedure](runtime.md#validate-hosts-and-the-existing-cluster)
for the basic allocation and model check.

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
