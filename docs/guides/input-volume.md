# Run the input-shape comparison

Use `large-input-shape` for the agreed comparison of wider short-chunk batches
with longer scalar chunks. Settings are defined in the
[experiment plan](../proposal/experiment-plan.md#input-shape-configuration-matrix)
and [tracked specification](../../configs/experiments/large/input-shape.toml).

## Matched 2,048-token ladder

Keep the exact source manifests and settings supplied by the preset. The two
arms share a scalar baseline; the endpoint belongs to the same study.
Preparing the preset generates the required output comparisons:

```bash
./scripts/study doctor large-input-shape --workflow prepare
./scripts/study prepare large-input-shape
```

Use the printed instance name with the
[reproduction procedure](reproducing-experiments.md). A CPU freeze does not prove
GPU fit. Validate each exact source limit and width, including padded batches,
the fixed output allowance and the longest merge on every required GPU. Follow
[capacity validation](calibration.md#maximum-inputoutput-capacity) and run the
[actual-input preflight](experiment-runner.md#cpu-preparation-preflight).

Capacity checks use new output directories and stop on failure. Do not lower a
width, truncate inputs or reduce the output allowance inside a frozen condition.
A proof at 2,000 source tokens does not certify a 2,048-token request.

## Analyze the collected results

Use the stopped, verified campaign copy for
[exports](result-exports.md) and
[output comparisons](instrumentation.md#offline-summary-comparison).
Retain actual widths, padding and generated work. The requested width is a
maximum, and equal nominal source tokens do not imply equal computation or
summary quality. Throughput and memory definitions are in the
[measurement reference](../reference/measurements.md).

The specialized offline reviewer accepts
`--purpose benchmark --benchmark-scope large-ladder` for this exact design.
Use `scripts/analyze_input_volume.py --help` for its input-layout requirements;
its retained-benchmark scope is a different design.

## Sixteen short requests versus one 32,000-token request

The historical `2000x16` benchmark used exactly 2,000-token chunks at widths one
and sixteen, and 32,000-token scalar chunks on 48 reports. Preserve those values
when reproducing it:

```bash
./scripts/study reproduce 2000x16
```

Its [records](../../evidence/input-shape-benchmark/README.md) and
[findings](../findings.md#sixteen-short-requests-versus-one-long-request) retain
its measurements and output-preservation decisions. They are not measurements
of the new exact-2,048 ladder.

## Retained calibration and offline review

The [input-shape calibration](../../evidence/input-volume-calibration/README.md)
and [larger scalar calibration](../../evidence/large-scalar-calibration/README.md)
have their own saved inputs and reproduction commands. Keep calibration,
synthetic capacity and repeated benchmark evidence separate.

For optional wider batches or NF4, follow the declared extension controls in the
[plan](../proposal/experiment-plan.md) and the [NF4 procedure](quantization.md).
Do not append these conditions to an existing frozen campaign.
