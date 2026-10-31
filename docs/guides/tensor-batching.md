# Tensor batching

Each Spark partition task admits a bounded window of documents in manifest
order, using `batching.max_inflight_documents` as the limit. The worker prepares
all source chunks in that window and processes the FIFO queue in groups of at
most `batching.chunk_width`. A batch may contain chunks from different documents,
and its final group may be partial.

After the window's chunks finish, the worker merges documents in order using
the fixed graphs and merge width one. The next window is admitted only after
those merges finish. Both partitioning policies use this window barrier for
width-one and batched runs; traces record the resulting admission/dependency
delay.

Each group is a real two-dimensional tensor passed to one Qwen `generate()`.
Exact formatted token IDs are left padded, with explicit attention masks; no
source or intermediate text is re-tokenized or truncated. Output slicing starts
after the padded input width. Each row is counted through its first EOS;
subsequent filler slots count as EOS-inactive waste. See the pinned
[Transformers generation guidance](https://huggingface.co/docs/transformers/v4.51.3/llm_tutorial).

Set chunk width in the configuration while keeping `merge_width=1`, FIFO order
and `formation_wait_ms=0`. The runner does not support intentional
batch-formation waits. Calibrate width two before testing width four, which
requires a separate memory check. The configured width is a maximum; actual
occupancy is measured during execution. Capacity evidence must cover all three
GPUs before that width is used for the complete three-GPU study.

Each trace row identifies its logical call and physical batch. It records
actual width and input padding, together with active generated tokens and
EOS-inactive slots, so every planned chunk/merge can be checked.

The batch duration appears on each logical row. Analysis counts its generation
timer once and takes the union of execution intervals on each host. Width
histograms count physical batches. If a batch fails, the trace identifies every
affected logical call and the error propagates without an automatic retry or
width/cap reduction.

Warmup is a fixed scalar synthetic call and is reported separately. Any
initialization cost on the first wider batch remains within complete-job time.

Run through the existing pipeline/experiment runner, then regenerate metrics
and ROUGE-L using `scripts/analyze_run.py`. Compare actual work, output hashes,
quality and occupancy across treatments; greedy batched decoding does not
promise byte-identical text. Older serial document runs use a different local
admission policy and must not be substituted for the new common width-one path.

Local verification:

```bash
.venv/bin/python -m unittest discover -s tests/unit -v
```

Unit tests check padding and masks, including EOS as pad, and the accounting of
EOS filler. They also check FIFO order and admission bounds for partial and
cross-document batches, with graph/ID restoration and complete failure traces.

GPU validation checks that widths greater than one actually execute, records
memory peaks, and verifies persistent model reuse and accepted final summaries
under both partitioning policies.
