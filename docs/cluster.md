# Shared Spark cluster

| Host | Role | GPU |
|---|---|---|
| `ecetesla1.uwaterloo.ca` | Spark master and worker | RTX 3070, 8 GiB |
| `ecetesla2.uwaterloo.ca` | Spark worker | RTX 3070, 8 GiB |
| `ecetesla4.uwaterloo.ca` | Spark worker | RTX 3070, 8 GiB |

The master is `spark://ecetesla1.uwaterloo.ca:17377`. Submit from `ecetesla1` to
the existing pool. The cluster owner manages service startup and shutdown.
If a service, worker or GPU driver is unavailable, contact the owner rather than
starting another pool or changing system drivers.

## Connection and execution

Set up your personal `.env` using the
[reproduction guide](guides/reproducing-experiments.md), then run locally:

```bash
./scripts/study connect af
```

Type `exit` to return to your local machine. Inspect the selected study with:

```bash
./scripts/study status af --remote
```

After booking an idle pool, validate the installed runtime and run the real-model
smoke check for a frozen study:

```bash
./scripts/study smoke af
```

The model smoke must end with `SHARED_CLUSTER_MODEL_SMOKE_OK`. Use the
[runtime procedure](guides/runtime.md) for worker setup and validation. Complete
[capacity and preparation checks](guides/calibration.md) before timing a new
configuration. Follow the reproduction guide to prepare, run and collect a study.

## Booking and shared-cluster rules

1. Use Discord `#cluster-booking` before Spark jobs or direct GPU tests.
2. Wait for the pool to be released, then post `BOOKED` before starting.
3. Post `RELEASED` after your jobs stop.

During the booking:

- Use the existing master/workers and one GPU cluster job at a time.
- Run benchmarks when no other users occupy the GPUs.
- Keep your tooling checkout and driver environment separate from other users.
- Exchange results through the shared result filesystem, not worker `/tmp`.
- Do not overwrite environments or frozen studies used by active jobs.
