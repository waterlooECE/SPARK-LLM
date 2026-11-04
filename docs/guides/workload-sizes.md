# Run workload-size and weak-scaling comparisons

Use `large-workload-scaling` and the
[combined specification](../../configs/experiments/large/workload-scaling.toml).
The exact counts and controls belong in the
[experiment plan](../proposal/experiment-plan.md), rather than a second matrix here.

## Shared campaign specification

```bash
./scripts/study doctor large-workload-scaling --workflow prepare
./scripts/study prepare large-workload-scaling
```

Use the printed instance name to inspect the plan and continue through the
[reproduction procedure](reproducing-experiments.md). Preparation creates frozen
inputs only; validate capacity and actual-manifest preparation before GPU work.
The size and weak-scaling groups share identical conditions within this campaign.
Do not import timings from a separate campaign merely because its counts match.

## Verify the inputs

Use the exact ordered [nested family](../../configs/workloads/large/README.md#weak-scaling-family).
Replay its source records with cached pinned assets:

```bash
.venv/bin/python scripts/prepare_data.py verify --config configs/local.toml \
  --manifests configs/workloads/large/weak-1000.json \
  configs/workloads/large/weak-2000.json configs/workloads/large/weak-3000.json
```

Verification checks source/reference hashes, token counts, membership and family
metadata. The selection receipt records the distribution bounds. The generic
`sizes` selector creates other candidate families; it does not reproduce these
ordered inputs or certify the additional weak-scaling bounds automatically.

## Collect and analyze

The study controller saves and verifies each result locally. Use its collected,
stopped copy for [exports](result-exports.md) and
[output-preservation checks](instrumentation.md#offline-summary-comparison).
The report keeps workload-size effects separate from weak-scaling efficiency;
see the [measurement definitions](../reference/measurements.md).

The earlier 16/32/48-report study retains its original scope. Reproduce it with
`./scripts/study reproduce workload-scaling`; its
[results](../findings.md#workload-size-and-reduced-weak-scaling) are separate from
new measurements.
