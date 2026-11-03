# Larger scalar-input capacity

All three RTX 3070 workers pass the separate 18,000-, 20,000- and 24,000-token
width-one checks. Each invocation tests a full-length source chunk and a
32,000-token scalar merge, forcing 256 output tokens. This is synthetic capacity
evidence, with no natural documents or benchmark timing observations.

The `s*.json` proofs and resolved configurations are unchanged original records.
`memory.csv` retains per-worker allocated/reserved peaks in bytes. The manifest
binds these files and identifies the complete raw archives retained locally.
Peak chunk reserved memory is 5.014, 5.223 and 5.648 GiB, respectively; merge
peaks are 6.619, 6.828 and 7.254 GiB. Reserved memory includes allocator caching
and differs from total sampled device memory.

Passing these scalar shapes does not establish capacity for wider batches or
locate the maximum feasible length. The earlier 16,384-token width-two OOM
remains a failure of a different padded shape. Natural-document results are
retained separately in [large-scalar-calibration](../large-scalar-calibration/README.md).
