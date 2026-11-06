# Run workload-size and weak-scaling comparisons

Use `large-workload-scaling` and the
[combined specification](../../configs/experiments/large/workload-scaling.toml).
The exact counts and controls belong in the
[experiment plan](../proposal/experiment-plan.md), rather than a second matrix here.

## Shared campaign specification

Select `large-workload-scaling` in [experiment preparation](prepare-experiment.md).
Use the printed instance name to inspect the plan and follow
[run and monitor](run-experiments.md). Preparation creates frozen
inputs only; complete that procedure's preflights before GPU work.
The size and weak-scaling groups share identical conditions within this campaign.
Do not import timings from a separate campaign merely because its counts match.

## Verify the inputs

Use the exact ordered [nested family](../../configs/workloads/reduced-500/README.md#workload-size-and-weak-scaling).
Replay its source records with cached pinned assets:

```bash
.venv/bin/python scripts/prepare_data.py verify --config configs/local.toml \
  --manifests configs/workloads/reduced-500/weak-500.json \
  configs/workloads/reduced-500/weak-1000.json \
  configs/workloads/reduced-500/weak-1500.json
```

Verification checks source/reference hashes, token counts, membership and family
metadata. The selection receipt records the distribution bounds. The generic
`sizes` selector creates other candidate families; it does not reproduce these
ordered inputs or certify the additional weak-scaling bounds automatically.

## Collect and analyze

Follow [collection](collect-results.md), then use the selected stopped copy for
[exports](result-exports.md) and
[output-preservation checks](instrumentation.md#offline-summary-comparison).
The report keeps workload-size effects separate from weak-scaling efficiency;
see the [measurement definitions](../reference/measurements.md).

The earlier 16/32/48-report study retains its original scope. Reproduce it with
`./scripts/study reproduce workload-scaling`; its
[results](../findings.md#workload-size-and-reduced-weak-scaling) are separate from
new measurements.
