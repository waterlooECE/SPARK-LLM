# GPU servers

## Ecetesla Spark pool

| Host | Role | GPU |
|---|---|---|
| `ecetesla1.uwaterloo.ca` | Spark master and worker | RTX 3070, 8 GiB |
| `ecetesla2.uwaterloo.ca` | Spark worker | RTX 3070, 8 GiB |
| `ecetesla4.uwaterloo.ca` | Spark worker | RTX 3070, 8 GiB |

The master is `spark://ecetesla1.uwaterloo.ca:17377`. Submit from `ecetesla1` to
the existing pool. The cluster owner manages service startup and shutdown.
If a service, worker or GPU driver is unavailable, contact the owner rather than
starting another pool or changing system drivers.

### Connection and execution

Use [server-tool setup](guides/prepare-experiment.md#set-up-server-tools-once)
for personal settings and SSH commands, then
[runtime setup](guides/runtime.md) for worker environments. Follow the
[experiment workflow](guides/reproducing-experiments.md#experiment-workflow)
to prepare, validate and run a study.

### Booking and shared-cluster rules

1. Use Discord `#cluster-booking` before Spark jobs or direct GPU tests.
2. Wait for the pool to be released, then post `BOOKED` before starting.
3. Post `RELEASED` after your jobs stop.

During the booking:

- Use the existing master/workers and one GPU cluster job at a time.
- Run benchmarks when no other users occupy the GPUs.
- Keep your tooling checkout and driver environment separate from other users.
- Exchange results through the shared result filesystem, not worker `/tmp`.
- Do not overwrite environments or frozen studies used by active jobs.

## Nebula

| Setting | Value |
|---|---|
| Host | `ece-nebula20.eng.uwaterloo.ca` |
| Account and workspace | `group6`, `/home/group6` |
| GPU | RTX PRO 6000 Blackwell Max-Q Workstation Edition |
| Group quota | 95,000,000 KiB soft limit; 100 GiB hard limit |
| Java home | `/usr/lib/jvm/java-21-openjdk-amd64` |

Use `ssh course-group6` when that alias is configured for the group account and
your own SSH key. Store project assets and results in the group workspace.
Filesystem free space does not replace the account quota; inspect it with
`quota -w`. Use an isolated environment with the experiment's declared versions.

All GPU work goes through `gpu-submit`. Its arguments are the executable and
arguments to run; it queues the command and prints a task ID and log path.
Use absolute executable paths. Jobs run as the group user with the `gpu-access`
group; the caller's activated environment is not a sufficient runtime binding.

### Queue behavior

The November 6 inspection of `/usr/local/bin/gpu-submit`, `gpu-cancel` and
`/opt/gpu-queue/tasks.py` established:

- One Celery worker uses `--concurrency=1 --pool=solo`, serializing queued jobs.
  Each account may have one waiting job; that slot is released when it starts.
- There is no `gpu-status` command. The queue uses a local Redis result backend,
  does not track the `STARTED` state, and expires results after one day.
  A `PENDING` result alone cannot distinguish queued from running work.
- A successful submission is not a completed application. Preserve the task ID,
  process outcome and application evidence in the study's own records.
- `gpu-cancel TASK_ID` revokes queued work. It does not request termination of
  an already running process.
- Each allocation starts its own Spark processes. The project records their
  completion and cleanup; see the [queue records](reference/study-cli.md#nebula-queue-records).
  Shared queue-service settings are managed by the server owner.
