# Shared Spark cluster

| Host | Role | GPU |
|---|---|---|
| `ecetesla1` | Spark master and worker | RTX 3070, 8 GiB |
| `ecetesla2` | Spark worker | RTX 3070, 8 GiB |
| `ecetesla4` | Spark worker | RTX 3070, 8 GiB |

The Spark master is `spark://ecetesla1.uwaterloo.ca:17377`.
The cluster owner manages service startup and shutdown. Developers submit jobs
to the existing cluster from `ecetesla1`; the launcher ships code to workers.

## Connection and execution

Follow the [connection and reproduction guide](guides/reproducing-experiments.md)
for the full sequence. Configure `.env` once, then use these local commands:

```bash
make connect
make status
```

After reserving an idle pool, `make smoke` checks all three GPUs with real Qwen
inference. It validates worker versions, CUDA execution and model loading.
A successful model smoke ends with `SHARED_CLUSTER_MODEL_SMOKE_OK`.
[Runtime setup](guides/runtime.md) covers worker restoration and dependency pins.

## Booking and shared-cluster rules

Use Discord `#cluster-booking` before Spark jobs or direct GPU tests. Wait until
the pool is released, post `BOOKED` when starting and `RELEASED` after your jobs stop.

- Use the existing master/workers and one GPU cluster job at a time.
- Run benchmarks when no other users occupy the GPUs.
- Keep each developer's tooling checkout and driver environment separate.
- Use the shared result filesystem, not worker `/tmp`, to exchange artifacts.
- Share source, specifications and small fixtures through the repository.

The runtime requires Python 3.12.14, Java 21, Spark 4.0.1 and PyTorch 2.6.0 with
CUDA 12.4. Missing services, workers or broken GPU drivers require the cluster
owner's help; do not start another cluster or alter system drivers.
