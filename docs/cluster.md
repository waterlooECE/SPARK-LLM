# Shared Spark Cluster

The project uses one shared Spark standalone cluster on the ECE GPU hosts.

| Host | Role | GPU |
|---|---|---|
| `ecetesla1` | Spark master + worker | NVIDIA RTX 3070 8 GiB |
| `ecetesla2` | Spark worker | NVIDIA RTX 3070 8 GiB |
| `ecetesla4` | Spark worker | NVIDIA RTX 3070 8 GiB |

Spark master:

```text
spark://ecetesla1.uwaterloo.ca:17377
```

Igor manages cluster start, stop, and bootstrap operations. Developers submit jobs to the existing cluster.

## Developer setup on ecetesla1

Each developer keeps their own clone of `SPARK-LLM` and their own driver-side Python environment.

Connect to `ecetesla1` with your Waterloo account:

```bash
ssh <your-wat-id>@ecetesla1.uwaterloo.ca
```

Open your repository clone:

```bash
cd /path/to/your/SPARK-LLM
```

Create the local project environment:

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -e .
```

The Spark driver runs from your `.venv` on `ecetesla1`.

Spark executors on `ecetesla1`, `ecetesla2`, and `ecetesla4` use the shared cluster Python environment.

## Test the current branch on the cluster

From the repository root on `ecetesla1`:

```bash
env PYTHON_BIN="$PWD/.venv/bin/python" ./scripts/submit_cluster.sh
```

With no arguments, the script runs `scripts/cluster_smoke.py`.

The smoke test checks:

- connection from the driver to the shared Spark master;
- distribution of the current checkout to executors;
- GPU resource assignment to Spark tasks;
- participation of all three expected worker hosts.

A successful run ends with:

```text
SHARED_CLUSTER_SMOKE_OK
```

## Submit another Python entry point

```bash
env PYTHON_BIN="$PWD/.venv/bin/python" \
  ./scripts/submit_cluster.sh path/to/job.py [job arguments...]
```

The submission script sends the Python code from your current branch to all Spark executors with `--py-files`.

You do not need to clone or install your branch separately on the worker hosts.

## Shared-cluster rules

- Do not start a second Spark master or worker set.
- Coordinate cluster tests with the team.
- Run one GPU cluster job at a time with the current shared configuration.
- Measured benchmark experiments require exclusive cluster use.
- Do not use executor-local `/tmp` files as interfaces between developers.
- Do not assume another developer's home directory is writable from Spark executors.
- Share code, configs, manifests, tests, and small fixtures through the repository.

If the cluster smoke test reports that the master is unavailable or fewer than three workers participate, contact Igor. Do not start another cluster.

## Current shared runtime

The shared worker runtime uses:

- Python 3.12;
- Spark / PySpark 4.0.1;
- PyTorch 2.6.0 + CUDA 12.4.

Model and dataset dependencies will be pinned when those components are implemented.
