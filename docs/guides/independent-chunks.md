# Validate independent-chunk execution

Use `large-execution-policy` for the agreed measured comparison and follow the
[reproduction procedure](reproducing-experiments.md). Inspect its frozen inputs
before launch. Capacity and actual-manifest preparation checks remain required.

The [execution reference](../reference/execution.md#independent-chunks) describes
chunk distribution, regrouping and clock handling. The comparison includes the
global barrier and shuffle; it does not isolate only the distribution unit.

## Matched comparison and offline reporting

The [tracked specification](../../configs/experiments/large/execution-policy.toml)
declares the matched pair. For a separate development check, set
`execution.scheduling_mode="independent_chunks"` in a development configuration
and use the [pipeline launcher](spark-execution.md#run). Keep its other controls
unchanged. Do not edit a retained campaign or replace its source.

`kind = "execution_policy"` requires exactly one condition of each mode. All
other configuration values must match, including model and generation settings.
Both conditions use the same source manifest and whole-document assignments;
those assignments determine merge placement in the independent path. A separate
pair can test equal-count placement. Conditions in a pair belong to the same
campaign stage and are matched by repetition.

After collection, use the [export procedure](result-exports.md).
`tables/execution-policy-pairs.csv` retains each matched repetition with stage
and shuffle evidence. Missing partners remain unavailable. Follow the
[offline quality procedure](instrumentation.md#offline-summary-comparison) on
the same stopped campaign copy.

## Verification

Run `make test` after code changes, then validate both execution modes on a booked,
idle GPU pool. Check actual chunk destinations, ordered regrouping, one model
load across stages and complete summaries. Keep source/call coverage and model
identity checks enabled. CPU tests do not establish distributed GPU execution.
