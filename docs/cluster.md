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

Use [server-tool setup](guides/prepare-experiment.md#set-up-server-tools-once)
for personal settings and SSH commands, then
[runtime setup](guides/runtime.md) for worker environments. Follow the
[experiment workflow](guides/reproducing-experiments.md#experiment-workflow)
to prepare, validate and run a study.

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
