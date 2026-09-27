# Experiment Execution Rules

Do not use smoke-test results as project measurements.

## Preconditions for a measured run

A measured run starts only when:

- the required pipeline components are merged;
- the unit and relevant integration tests pass;
- the shared cluster has all expected workers available;
- no other team job is using the cluster;
- the workload and experiment configuration are versioned;
- the code revision being measured is known.

## Run identity

Every measured run has a unique run ID.

Run ID format:

```text
YYYYMMDD-HHMMSS-<short-commit>-<short-label>
```

Example run ID:

```text
20261020-143000-a1b2c3d-moderate-balanced-p3
```

## Required run metadata

Each measured run records:

- run ID;
- Git commit SHA;
- configuration identifier/path;
- dataset name, configuration, split, and revision;
- model name and revision;
- precision;
- source chunk size;
- generation limit;
- workload identifier;
- workload size;
- partitioning policy;
- GPU worker count `p`;
- Spark partition count `K`;
- random seed when applicable;
- repetition number;
- participating worker hosts;
- start/end time;
- total runtime;
- per-partition/document measurements required by the analysis.

Measurement issues define the metrics schema. Every measured run records the metadata above.

## Result layout

Use one directory per run:

```text
results/
  <run-id>/
    run.json
    metrics.json
    partitions.csv
```

`run.json` contains provenance/configuration.

`metrics.json` contains run-level aggregate measurements.

`partitions.csv` contains the partition-level measurements required for load-imbalance and scalability analysis.

Do not store datasets, model weights/caches, large generated summaries, Spark event logs, or other large raw outputs in Git.

## Development run versus measured run

Development-run scope:

- a tiny synthetic or sampled workload;
- fewer records;
- temporary instrumentation;
- repeated manual execution.

Development-run results are not project measurements.

A measured run uses a versioned experiment configuration and is preserved with its run metadata and measurements.

## Experiment launcher

Cluster submission entry point:

```bash
env PYTHON_BIN="$PWD/.venv/bin/python" \
  ./scripts/submit_cluster.sh <python-entry-point> [args]
```

The experiment entry point is `scripts/run_pipeline.py`.

Until `scripts/run_pipeline.py` is implemented, do not add separate benchmark launchers in feature branches. Add only the code required to validate the component being developed.

## Repetition and exclusivity

Repeated measured runs must use the same versioned configuration except for the explicitly varied repetition/seed fields.

Run only one measured GPU job at a time on the shared cluster under the current three-worker configuration.
