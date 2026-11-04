# Validate tensor batching

Use the fixed widths in the [experiment plan](../proposal/experiment-plan.md)
for measured studies. The [execution reference](../reference/execution.md#tensor-batching)
defines the FIFO document window, tensor padding and scalar merge behavior.

Before using a different width, run the
[capacity diagnostic](calibration.md#maximum-inputoutput-capacity) on each
required GPU, then complete calibration documents with the same admission and
inference controls. Check that wider batches actually execute; requested width
alone does not establish occupancy.

Run the pipeline through the [study procedure](reproducing-experiments.md).
Collect the results and inspect actual chunk-width histograms, padding and
EOS-inactive slots with the [exporter](result-exports.md). Check output differences
with the [quality command](instrumentation.md#offline-summary-comparison).

For code changes, run `make test` and the relevant
[integration checks](testing.md). Verify persistent model reuse, full source/call
coverage and accepted final summaries under both placement policies. CPU tests
alone do not establish working GPU batching or a feasible width.
