# Chunk size and batching

For the comparison of one longer input with several fixed 2,048-token inputs,
use the separate [input-volume study](input-volume.md). This guide describes
the rectangular size-by-width design retained by the earlier campaign.

Use this procedure for a separately declared size-by-width grid. The retained
[measurements](../findings.md#chunk-size-sensitivity-and-width-two-batching)
and [capacity records](../../evidence/chunk-size-padding-capacity/README.md)
have their own historical scope. They do not certify new shapes or software.

## Select feasible settings

Take the source limits and common higher width from the declared specification.
Check them in increasing order and keep a separate scalar-only proof when a
size is used only at width one.

Larger chunks increase input length per call without changing the source
documents or their total source-token count. Source tokens and the chat wrapper,
together with the fixed output allowance, must fit the context limit. A condition
that exceeds it cannot be made to fit by truncating documents or reducing the
output cap.

On the configured driver, run a separate capacity check for each size, using a
new shared output directory every time. For example:

```bash
.venv/bin/python scripts/submit_cluster.py \
  --config configs/local.toml scripts/check_batch_capacity.py \
  --config configs/local.toml --chunk-source-tokens 4096 --widths 1 2 \
  --output /absolute/shared/path/to/capacity-s4096
```

The override is saved in `resolved-config.json`. The diagnostic forces full
chunks, left-padded full/half-length batches and the full output allowance on
every allocated GPU, and checks the longest scalar merge. Retain failures and
successful memory evidence using the [calibration procedure](calibration.md).
Review device memory and allocated/
reserved peaks, then run complete calibration documents to check actual batch
occupancy, exact source coverage, accepted summaries and quality at each setting.
Synthetic success alone is insufficient for a measured condition.

Use `--widths 1` for a separate scalar-only proof. This lets a larger size be
checked without requiring width two to fit. A failed diagnostic records its
requested widths and source limit; it does not establish success for an earlier
width in that invocation. Keep any successful scalar-only proof separately.

Choose a common higher width that fits every retained size. A size that fits at
width one may fail at width two. Record that limitation; use a smaller size for
the controlled grid and remove infeasible size pairs before freezing. If testing
the largest scalar-only size is useful, declare it as a separate condition outside
this comparison. Width four requires its own
capacity checks. There is no automatic search, fallback, retry or cap reduction.
Capacity on two workers does not validate a later three-worker campaign.

## Freeze and run

Use [the example specification](../../configs/experiments/chunk-size-batching.example.toml).
It selects token-balanced placement on one high-variability manifest and inherits
GPU count, partition count, document admission and other controls from its base
configuration. Keep the optional study small; additional placement policies or
workloads require separate groups only when needed.

Each condition sets `chunk_source_tokens` and `chunk_width`. A
`chunk_size_batching` comparison requires at least two sizes, each at width one
and the same higher width. The freezer rejects differences in source manifest,
partition membership, placement policy, scheduling or other inference controls.
Merges remain scalar with the same payload/output limits and source-derived
planning rule. Each size has its own graph; widths at a fixed size must use the
same graph. Policy C's existing scalar calibration cannot be reused for this grid.

Freeze the reviewed specification through the
[runner procedure](experiment-runner.md#freeze-a-campaign), then inspect the
resolved conditions and required output pairs before execution. Use a separate
calibration-purpose campaign for calibration documents. Do not change settings
inside a frozen campaign or replace an infeasible cell with a lower width.

## Read the comparison

`reports/summary.json` includes `chunk_size_batching`:

- `batching_by_chunk_size` compares width one with the higher width at each size.
- `chunk_size_effects` compares each larger size with the smallest declared size
  at each fixed width. This reference is explicit and is not a previous run.

Use the [export procedure](result-exports.md) and declared
[output checks](instrumentation.md#offline-summary-comparison) on a stopped copy.
Keep changed chunk/merge counts, generated work and actual batch widths visible.
A larger source limit changes the summarization graph, so its timing ratio does
not isolate GPU execution on equal output work. See the
[measurement definitions](../reference/measurements.md).
