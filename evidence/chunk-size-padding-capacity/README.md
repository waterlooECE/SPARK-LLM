# Padded chunk capacity

These checks investigate the OOM in the 16,384-token, width-two condition of
campaign `e5d3e6fdb0cab112e29d`. Its failed batch contained source payloads of
16,384 and 6,853 tokens, with 9,531 padding positions in the shorter row.
The earlier capacity screen used uniform rows. The successful calibration's
longest padded row at this size contained only 3,573 source tokens.

The new diagnostic tests uniform batches at widths one and two, a padded
full/half-length batch at width two, and the longest scalar merge. Every call
forces 256 output tokens. Inference source and controls match the benchmark;
the capacity diagnostic and offline reporting source differ.

| Source chunk tokens | Padded width-two result | Padded peak reserved memory (GiB) | Longest-merge peak (GiB) |
|---|---|---:|---:|
| 2,048 | Pass on all three GPUs | 3.52 | 6.39 |
| 4,096 | Pass on all three GPUs | 3.98 | 6.58 |
| 8,192 | Pass on all three GPUs | 5.15 | 6.75 |
| 12,288 | Pass on all three GPUs | 6.78 | 7.32 |
| 16,384 | OOM; diagnostic failed | unavailable | not reached |

The new OOM occurred on `ecetesla1`; the benchmark OOM occurred on `ecetesla2`.
The other diagnostic workers were cancelled, so this is not three independent
OOM observations. Uniform width-two batches completed before the failure.
Reserved memory is a PyTorch allocator measurement, not total device use.
Exact bytes for completed cases and each invocation's success flag are in
[memory.csv](memory.csv).

A tiny CPU-only check in the pinned worker environment confirms that uniform
rows omit the explicit causal mask, while padded rows materialize it. At the
failed benchmark's formatted length, a two-row FP16 mask contains 1,080,305,424
bytes, about 1.01 GiB. This supports the padding-related capacity explanation;
it does not isolate every contribution to allocator pressure. No allocator
setting, batch width, output cap or inference backend was changed.

Each `s<size>.tar.gz` preserves the diagnostic's original output and captured
package. The failed proof retains per-worker progress and its failure marker.
`control.tar.gz` retains ownership checks, commands, logs and local collection
receipts. `launch-source.tar.gz` retains the submission source and resolved input
configurations. The two `benchmark-*.tar.gz` archives retain the original failed
attempt and frozen campaign inputs. They do not contain the other benchmark
attempts. Installed environments, model weights and full dataset caches are
excluded. [screen.json](screen.json) links these records and their scope.

All nine archives have SHA-256 companions and internal per-file checksums.
Verify or extract without running inference:

```bash
.venv/bin/python scripts/bundle_results.py verify \
  evidence/chunk-size-padding-capacity/s16384.tar.gz
.venv/bin/python scripts/bundle_results.py extract \
  evidence/chunk-size-padding-capacity/s12288.tar.gz \
  --output results/padded-capacity-s12288
```

The failed 16,384-token invocation cannot supply a successful capacity proof.
Passing smaller settings establishes feasibility for the tested shapes on this
pool. It supplies no throughput result or assurance about every allocator history.
See the [capacity guide](../../docs/guides/calibration.md).
