# Check batching and partition-count comparisons

The [principal preset](principal-campaign.md) includes the agreed batching and
partition-count groups. Their settings are defined in the
[experiment plan](../proposal/experiment-plan.md); do not edit a frozen campaign
or submit duplicate scientific conditions to add another comparison label.

## Declare comparisons before freezing

For a separate development specification, add `[[comparisons]]` entries after
defining its conditions. Use `kind="batching_interaction"` for matched A/B at
width one and one calibrated higher width, or `kind="partition_count"` for A/B
at two partition counts. Each group names all four condition IDs. Keep the
source manifest and every undeclared control fixed.

The freezer validates the group through the
[runner procedure](experiment-runner.md#freeze-a-campaign). Conditions may belong
to several groups without being submitted again.

## Inspect a collected campaign

Use the [export procedure](result-exports.md) on a stopped, verified copy.
`campaign-summary.json` retains `batching_interactions` and
`partition_count_sensitivity`. Check accepted/planned counts and missing partners
before using a contrast. A four-cell contrast needs all four accepted conditions
in the repetition.

Inspect actual chunk-width histograms for batching, and retain task ratios and
planning costs for partition-count comparisons. Use the
[measurement definitions](../reference/measurements.md#sensitivity-contrasts)
for signs and denominators. Run the declared
[output-preservation check](instrumentation.md#offline-summary-comparison)
separately from timing analysis.
