# Run experiments and reproduce results

Commands run from your local repository root unless stated otherwise.
Use the [procedure index](#questions-and-guides) for a particular task and the
[CLI reference](../reference/study-cli.md) for command options.

## Choose an experiment

For new measurements, choose a preset from this table. Each preset supplies the
agreed experimental settings; the [configuration plan](../proposal/experiment-plan.md#experiment-configurations)
contains the full matrix.

| Preset name | Experiment |
|---|---|
| `af` | Natural-workload placement and partition counts |
| `large-principal` | Strong scaling and principal controls, including batching |
| `large-execution-policy` | Document-owned versus independent chunks |
| `large-workload-scaling` | Workload size and reduced weak scaling |
| `large-estimated-compute` | Estimated-compute placement versus A/B |
| `large-input-shape` | Short tensor batches versus longer scalar chunks |

### Historical study names

These names retain earlier workloads and settings. Use them to inspect or
continue the corresponding retained study. Where preparation is supported,
it keeps those historical controls.

| Study name | Description |
|---|---|
| `principal` | Original FP16 principal and natural-workload study |
| `2000x16` | Original 2,000-token width-sixteen versus 32,000-token scalar benchmark |
| `chunk-size` | Complete-document chunk-size calibration |
| `chunk-size-benchmark` | Chunk-size and width-two batching benchmark |
| `estimated-compute` | Original A/B/C placement comparison |
| `input-volume` | Input-shape calibration |
| `large-scalar` | Long scalar-input calibration |
| `execution-policy` | Original document-owned versus independent-chunk comparison |
| `workload-scaling` | Original workload-size and reduced weak-scaling study |

### Select a prepared or existing study

For `plan`, `resume`, `status`, `collect` and `analyze`, use an existing study
name from the tables or your own prepared instance. Preparation prints its full
name after `Prepared fresh study:`. For a new experiment, prepare its preset
first and select that printed instance. For example, `prepare af` creates an
`af-<timestamp>` instance; the short name `af` still selects the existing AF study.

List names registered in this checkout when you need to find a prepared instance:

```bash
./scripts/study studies
```

Set the selection once in your terminal:

```bash
printf 'Study name: '
read -r study
```

At the prompt, enter a real name such as `af`, or paste the full identifier from
your preparation output. `"$study"` inserts this name into the following commands.
Repeat the selection in a new terminal. `INSTANCE_ID` in reference notation
means this selected name; it is not a registered study.

Names are local to this checkout. To continue an instance prepared elsewhere,
complete the [instance handoff](prepare-experiment.md#share-a-prepared-instance).

## Experiment workflow

### 1. Install locally

[Clone the agreed branch and install the project](install.md). Run its local
checks before continuing.

```bash
make setup
```

### 2. Set up server tools (once)

Choose a preset from the first table. The commands below use `large-input-shape`.

```bash
preset=large-input-shape
make init
```

Configure your personal `.env` and server prerequisites using
[server-tool setup](prepare-experiment.md#set-up-server-tools-once), then deploy
from your local checkout:

```bash
./scripts/study deploy "$preset"
./scripts/study remote-setup "$preset"
```

### 3. Prepare the experiment

Freeze the selected settings and install a separate study instance:

```bash
./scripts/study doctor "$preset" --workflow prepare
./scripts/study prepare "$preset"
```

Use [study selection](#select-a-prepared-or-existing-study) to set `study` to the
new name printed by preparation, then inspect its plan:

```bash
./scripts/study plan "$study"
```

### 4. Prepare the runtime and caches

Use the instance's frozen configuration for [worker environments and model assets](runtime.md#select-frozen-inputs).
Prepare the driver's [dataset/tokenizer cache](data-preparation.md#cache-inputs-for-a-prepared-study).

### 5. Book the pool and validate readiness

Follow the [booking rules](../cluster.md#booking-and-shared-cluster-rules).
Use the existing Spark services.

```bash
./scripts/study smoke "$study"
```

Complete the other [session checks](run-experiments.md#validate-before-a-session),
including exact-shape capacity and actual-manifest CPU preparation preflight.

### 6. Run and monitor

```bash
./scripts/study resume "$study" --analyze
./scripts/study status "$study" --watch
```

Keep the controlling computer awake and connected. The controller copies and
verifies each run automatically.

### 7. Finish and inspect results

Check the final status and [analysis outputs](result-exports.md).
Release the booking after the execution controller stops and no GPU work remains.

After the full workflow stops, collect a whole-study snapshot only if needed:

```bash
./scripts/study collect "$study"
```

See [collection](collect-results.md) for storage paths and verification.

## Questions and guides

| Task | Guide |
|---|---|
| Get or update the repository | [Local installation](install.md) |
| Connect and deploy tools | [Server-tool setup](prepare-experiment.md#set-up-server-tools-once) |
| Find Spark hosts and book the pool | [Shared cluster](../cluster.md) |
| Set up worker environments and models | [Runtime setup](runtime.md) |
| Prepare the dataset/tokenizer cache | [Data preparation](data-preparation.md#cache-inputs-for-a-prepared-study) |
| Start, monitor or resume experiments | [Run experiments](run-experiments.md) |
| Collect results | [Collection](collect-results.md) |
| Generate figures from your results | [Analysis exports](result-exports.md) |
| Change experiment settings | [Configuration variants](prepare-experiment.md#change-a-configuration-before-preparing) |
| Continue the same instance from another checkout | [Instance handoff](prepare-experiment.md#share-a-prepared-instance) |

## Continue an existing study

Agree who controls the instance. From another checkout, follow the
[handoff procedure](prepare-experiment.md#share-a-prepared-instance) first.
Use its existing instance ID and follow [run recovery](run-experiments.md#investigate-interrupted-or-failed-work).
If another computer advanced a stopped study, [collect its results](collect-results.md)
before reviewing the local plan. Changed code or scientific settings require a
new prepared instance.

## Work with saved results or publications

| Task | Guide |
|---|---|
| Regenerate figures from compact measurements | [Rebuild figures](reproduce-results.md) |
| Build the paper PDF | [Build the report](../report/how-to.md) |
| Edit the PowerPoint | [Update the presentation](../presentation/README.md) |
| Change code and choose checks | [Development](development.md) |

Publication regeneration uses tracked compact inputs without historical raw
archives or server access. Adopting new measurements and updating the
presentation remain separate, reviewed changes.
