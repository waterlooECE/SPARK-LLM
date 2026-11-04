# Choose a configuration

For new measurements, select a preset in the
[study catalog](../docs/guides/reproducing-experiments.md#choose-an-experiment).
Follow [experiment preparation](../docs/guides/prepare-experiment.md) to freeze a
separate instance. The files here have different roles:

| Files | Role | When to use them |
|---|---|---|
| [studies.toml](studies.toml) | Registry of preset names, campaign directories and saved reproduction recipes | Select a named workflow, or register a separate design |
| [experiments/large/](experiments/large/README.md) | Current specifications for the larger workloads | Prepare `af` or the `large-*` presets |
| [experiments/natural-partition.example.toml](experiments/natural-partition.example.toml) | Original design corresponding to the separate AF natural-placement study | Inspect its retained settings; fresh `af` preparation uses [large/natural-partition.toml](experiments/large/natural-partition.toml) |
| [default.toml](default.toml) | Complete shared runtime and inference configuration | Supply the base controls used by the large specifications |
| [development-two-gpu.toml](development-two-gpu.toml) | Two-worker development configuration | Use the host and integration checks that explicitly select it |
| Ignored `local*.toml` and `local*.json` | Personal development configurations | Make direct development checks or supply an explicitly selected base configuration |
| Other `experiments/*.example.toml` | Earlier designs or specialist templates | Follow the procedure that names that file; do not treat all examples as current presets |
| [workloads/af/](workloads/af/) and [workloads/large/](workloads/large/README.md) | Ordered source selections and construction records | Use the exact manifest named by the selected specification |
| [quality/study-fp16-20261031/](quality/study-fp16-20261031/) | Output-pair declarations for the historical principal/natural campaigns | Reproduce those campaigns only |

The [selection instructions](../docs/guides/reproducing-experiments.md#select-a-prepared-or-existing-study)
explain which identifier to use for a prepared instance. Historical presets
retain their original settings; current preparation uses tracked specifications.

## Where to change a setting

Set personal paths through [server-tool setup](../docs/guides/prepare-experiment.md#set-up-server-tools-once).
Preparation rebinds only `WORKER_PYTHON` and `MODEL_CACHE` from personal settings.
These fields do not override scientific choices. Policy C requires compatible
calibration and screening evidence, so changing its cache path can require
separately validated evidence.

A specification selects its `base_config`, manifests, repetition count and
run-order seed. Each condition supplies the settings varied in that experiment,
such as `gpu_workers`, `partitions`, `chunk_source_tokens` and `chunk_width`.
Condition overrides take precedence over the base configuration. Relative paths
in a specification resolve from the directory containing that specification.
The [execution reference](../docs/reference/execution.md#campaign-specifications)
lists the supported controls.

Editing `configs/local.toml` has no effect on a preset whose `base_config` points
to `default.toml`. For a different experiment, copy the appropriate specification
and, when needed, its base configuration. Give the design its own registry entry
and declare its comparisons before preparing it. The
[variant procedure](../docs/guides/prepare-experiment.md#change-a-configuration-before-preparing)
shows the sequence.

Once frozen, a campaign uses its saved configuration and source. Changes to code,
workload selections, generation controls or the comparison design require a new
campaign. Resume and explicit retries use the original frozen inputs. Controller
options such as `--max-hours` limit execution without changing those inputs.

## Keep historical and construction records

The large workload specification uses the strict `weak-*` manifests for both
workload-size and weak-scaling comparisons. The `size-*` manifests retain an
earlier, separate construction and its failed strict weak-scaling gate. See the
[workload records](workloads/large/README.md#workload-size-family) before choosing
inputs with similar names.

The 32,000-token input-shape example remains linked from its
[historical capacity evidence](../evidence/input-shape-32000-capacity/README.md).
Other examples can refer to locally prepared data or settings that are absent
from a clean checkout. A missing current command reference is not evidence that
a file is safe to delete. Retained campaign configurations, manifests and source
keep their original bytes.
