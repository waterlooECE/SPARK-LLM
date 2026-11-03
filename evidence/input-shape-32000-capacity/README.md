# Capacity for the 32,000-token input-shape comparison

The requested shapes are sixteen 2,000-token source requests in one tensor
batch and one 32,000-token source request. Both pass on all three RTX 3070
workers using FP16 and 256 forced output tokens per request. The batch proof
covers the ordered prefix 1/2/4/6/8/16, full rows, left-padded full/half-length
rows and the longest 32,000-token scalar merge. These are synthetic capacity
checks, outside benchmark timing and summary-quality evidence.

At width sixteen, the full and padded chunk cases peak at 7.029 GiB PyTorch
reserved memory; the largest allocated peak is 5.920 GiB. The separate scalar
32,000-token proof peaks at 6.834 GiB reserved. Allocator measurements differ
from sampled total device memory and do not measure GPU utilization.

The JSON proofs and resolved configurations are unchanged original outputs.
`memory.csv` exposes every completed per-worker case in bytes. The manifest
binds these files and identifies the complete local raw archives; datasets,
installed environments and repeated source copies are not included here.
The batch deployment uses the unchanged inference, execution and partitioning
source from the scalar proof. Its capacity diagnostic extends the accepted
width ladder; recorded source hashes retain that distinction.

Natural document runs can underfill a requested batch and contain short tail
chunks. The [study guide](../../docs/guides/input-volume.md) and
[example specification](../../configs/experiments/input-shape-32000.example.toml)
retain these controls and the separate per-request output allowances.
