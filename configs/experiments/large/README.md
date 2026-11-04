# Larger-workload specifications

These specifications use the [nine study groups](../../../docs/experiments.md).
They are separate from historical presets and retained campaign settings.
`base_config` supplies the pinned runtime controls. `./scripts/study prepare`
resolves the personal worker/cache paths from one `.env` and installs only the
new frozen inputs, without submitting inference.

| Preset and specification | Study group | Documents per run | Conditions / jobs / output pairs |
|---|---|---:|---:|
| `large-principal`: [principal.toml](principal.toml) | 1–3 and the AF01 batching check in 4 | 1,000 | 28 / 84 / 102 |
| `large-execution-policy`: [execution-policy.toml](execution-policy.toml) | 5 | 1,000 | 2 / 6 / 3 |
| `large-workload-scaling`: [workload-scaling.toml](workload-scaling.toml) | 6–7 | 1,000 / 2,000 / 3,000 | 10 / 30 / 15 |
| `large-estimated-compute`: [estimated-compute.toml](estimated-compute.toml) | 8 | 1,000 | 3 / 9 / 9 |
| `large-input-shape`: [input-shape.toml](input-shape.toml) | 9, including its endpoint | 1,000 | 11 / 33 / 45 |

The existing [AF campaign](../natural-partition.example.toml) covers natural
placement in Study 4 and keeps its identity and accepted observations. The AF01
batching check in the principal specification has contemporary width-one/four
controls; it does not silently reuse separate AF timings.

Studies 6 and 7 use the same [strict nested family](../../workloads/large/weak-selection.json).
Their 3,000-document, three-GPU A/B conditions have identical scientific inputs.
The combined specification submits those conditions once, giving ten unique
conditions and thirty jobs. The fifteen output pairs compare A/B on the same
manifest; cross-size timing comparisons do not claim text equality across
different document sets. The size-only selection records are not the launch
inputs.

Study 9 has eleven configurations, 33 jobs and 45 output comparisons. Its largest
matched row is 2,048×15 versus 30,720×1. A separate endpoint campaign and a second
workload are not needed. Widths above fifteen and the long-chunk width-two grid
are conditional extensions outside these launch specifications.

Freeze each campaign with its own assignments, seeded order and output-pair
declarations. The [analysis protocol](analysis.json) fixes common reporting rules.
Tracked-spec preparation does not fall back to historical campaigns or archives.
Policy C also requires its calibrated cache controls and target-specific screen;
a changed personal `MODEL_CACHE` needs separately validated evidence.

A successful CPU freeze does not establish GPU capacity or actual-manifest
preparation feasibility. Check the exact selected shapes, output allowance and
longest merges on every required GPU before execution. Retained proofs at 2,000
or 24,000 source tokens keep their original scope.

Use the [reproduction guide](../../../docs/guides/reproducing-experiments.md) for
setup and commands.
