# Synthetic chunk-size capacity

Three-GPU FP16 capacity checks cover source chunk sizes 2,048, 4,096, 8,192,
12,288 and 16,384 at tensor widths one and two. Every check forces 256 generated
tokens per request and a scalar merge with a 32,000-token payload. All five
settings pass on `ecetesla1`, `ecetesla2` and `ecetesla4`.

| Source chunk tokens | Width-one chunks (GiB) | Width-two chunks (GiB) | Longest merge (GiB) |
|---|---:|---:|---:|
| 2,048 | 3.24 | 3.52 | 6.39 |
| 4,096 | 3.57 | 3.98 | 6.58 |
| 8,192 | 4.05 | 4.87 | 6.48 |
| 12,288 | 4.41 | 5.64 | 7.25 |
| 16,384 | 4.85 | 6.50 | 6.50 |

Values are the largest PyTorch reserved-memory peaks across the three GPUs,
not total device memory. Allocator caching means reservations need not increase
monotonically across separate jobs. Exact allocated/reserved bytes are in
[`memory.csv`](memory.csv); [`screen.json`](screen.json) records the case and
archive identities. A pass applies to these input/output shapes and widths.
The 16,384-token size is the largest candidate tested, not an established device
capacity limit. These synthetic probes do not measure natural-document batch
occupancy, throughput or summary quality.

The 2,048-token proof is reused from the earlier three-GPU capacity check. Its
inference controls and all ten generation-source hashes match the selected
runtime. The other four proofs are separate new checks, performed in increasing
size order after reviewing memory evidence. There were no GPU failures or
automatic fallbacks.

Each `s<size>.tar.gz` retains `capacity.json`, resolved configuration, worker
identities, request/execution events and the captured package source. Its
SHA-256 companion and internal manifest bind the original bytes.
`launch-source.tar.gz` retains the frozen submission and diagnostic entry points.
`control.tar.gz` retains pre-run ownership checks, exact launch arguments,
driver logs and local verification receipts. Installed environments and model
weights are excluded. These probes are separate from benchmark run counts.

Verify or extract a proof locally without loading a model:

```bash
.venv/bin/python scripts/bundle_results.py verify \
  evidence/chunk-size-capacity/s16384.tar.gz
.venv/bin/python scripts/bundle_results.py extract \
  evidence/chunk-size-capacity/s16384.tar.gz \
  --output results/capacity-s16384
```

The [capacity guide](../../docs/guides/chunk-size-batching.md) describes execution
on an allocated idle pool. Use the saved configuration and source when replaying
a proof. Keep synthetic capacity evidence separate from complete-document
calibration and measured comparisons.
