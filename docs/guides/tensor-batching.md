# Validate tensor batching

Use the fixed widths in the [experiment plan](../proposal/experiment-plan.md)
for measured studies. The [execution reference](../reference/execution.md#tensor-batching)
defines the FIFO document window, tensor padding and scalar merge behavior.

Before using a different width, run the
[capacity diagnostic](calibration.md#maximum-inputoutput-capacity) on each
required GPU, then complete calibration documents with the same admission and
inference controls. Check that wider batches actually execute; requested width
alone does not establish occupancy.

Run the pipeline through the [run procedure](run-experiments.md), then
[collect results](collect-results.md). Inspect actual chunk-width histograms,
padding and EOS-inactive slots with the [exporter](result-exports.md). Check output
differences with the [quality command](instrumentation.md#offline-summary-comparison).

For code changes, follow [development checks](development.md) and the relevant
[integration checks](testing.md). Verify persistent model reuse, full source/call
coverage and accepted final summaries under both placement policies.
