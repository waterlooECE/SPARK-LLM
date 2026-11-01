# Historical input-limit validation

Tested on `ecetesla1` on September 27, 2026, using Qwen2.5-1.5B-Instruct
on one RTX 3070, FP16, SDPA attention, batch size one, and KV caching.
Runtime: PyTorch 2.6.0+cu124 and Transformers 4.49.0.

- Chunk input: 2,048 source tokens.
- Merge input: 32,000 source tokens, before adding the prompt.
- Output allowance: 256 tokens.
- Largest merge: 32,057 input tokens including the prompt; 6.85 GiB peak reserved GPU memory.

All 19 calls passed, including a three-level merge bookkeeping check.
Larger capacity inputs repeated generated summary text. This test does not
validate summary quality, the pipeline merge implementation, or Spark worker reuse.

The historical diagnostic used text-based source and merge handling that differs
from the implemented pipeline.
For current exact-token batch and merge capacity checks, use the
[production-backend calibration diagnostic](../../guides/calibration.md).
Recheck capacity when changing runtime, attention, precision, batching, prompts
or output allowance.
