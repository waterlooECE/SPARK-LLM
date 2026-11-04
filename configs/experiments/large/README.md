# Larger-workload specifications

These specifications implement the [nine study groups](../../../docs/experiments.md).
The [configuration matrix](../../../docs/proposal/experiment-plan.md#experiment-configurations)
maps each preset to its specification and defines the workloads and controls.
Its [campaign counts](../../../docs/proposal/experiment-plan.md#campaign-counts)
account for shared conditions and required output pairs.

Follow [experiment preparation](../../../docs/guides/prepare-experiment.md) to
freeze a separate instance. Use the [configuration inventory](../../README.md)
for base-configuration precedence and personal path rebinding, and
[study selection](../../../docs/guides/reproducing-experiments.md#select-a-prepared-or-existing-study)
for the identifier used by subsequent commands.

## Workloads and analysis

The [workload records](../../workloads/large/README.md) distinguish the strict
nested family used by the combined size/weak-scaling study from the earlier
size-only selections. Use the manifests named by the selected specification.

The larger-study presets use the [shared analysis protocol](analysis.json).
AF uses its separate [natural-placement protocol](../natural-partition-analysis.json).
Tracked-spec preparation does not fall back to historical campaigns or archives.

Complete the [session preflights](../../../docs/guides/run-experiments.md#validate-before-a-session)
before execution.
