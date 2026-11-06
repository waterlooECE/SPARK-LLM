# Larger-workload specifications

These specifications implement Studies 1–8 in the [experiment list](../../../docs/experiments.md).
Study 9 uses its [separate Nebula specification](../nebula/README.md).
The remaining studies use [500-report workloads](../../workloads/reduced-500/README.md),
or 500/1,000/1,500 reports for size and weak scaling. The separate AF campaign
retains 1,000 reports per run.
Prepare `large-shared` to execute their remaining measurements through
[run-programme.toml](run-programme.toml). It references the individual definitions
and reuses exact matching conditions. The existing AF campaign remains separate.
The [configuration matrix](../../../docs/proposal/experiment-plan.md#experiment-configurations)
maps each preset to its specification and defines the workloads and controls.
Its [campaign counts](../../../docs/proposal/experiment-plan.md#campaign-counts)
account for shared conditions and required output pairs.

The other TOML files define the component experiments and can also prepare
standalone studies. Their settings are the inputs to the shared programme;
they are not additional campaigns to launch when using `large-shared`.

Follow [experiment preparation](../../../docs/guides/prepare-experiment.md) to
freeze a separate instance. Use the [configuration inventory](../../README.md)
for base-configuration precedence and personal path rebinding, and
[study selection](../../../docs/guides/reproducing-experiments.md#select-a-prepared-or-existing-study)
for the identifier used by subsequent commands.

## Workloads and analysis

The [workload records](../../workloads/reduced-500/README.md) define the reduced
profiles and strict nested family. Use the manifests named by the selected
specification. Earlier parent selections remain available for source replay.

The larger-study presets use the [shared analysis protocol](analysis.json).
AF uses its separate [natural-placement protocol](../natural-partition-analysis.json).
Tracked-spec preparation does not fall back to historical campaigns or archives.

Complete the [session preflights](../../../docs/guides/run-experiments.md#validate-before-a-session)
before execution.
