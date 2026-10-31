# Tensor batching

Spark partition tasks now admit bounded windows of documents in manifest order
(`batching.max_inflight_documents`). The worker prepares all source chunks in
that window and processes the FIFO queue in groups of at most
`batching.chunk_width`. A batch may cross document IDs. The final group can be
partial. After that window's chunks finish, documents are merged in order using
the unchanged fixed graphs and merge width one; only then is another window
admitted. This deliberate window barrier is common to width-one and batched
runs and is visible as admission/dependency delay in traces. Both partitioning
policies use the same implementation and bounds.

Each group is a real two-dimensional tensor passed to one Qwen `generate()`.
Exact formatted token IDs are left padded, with explicit attention masks; no
source or intermediate text is re-tokenized or truncated. Output slicing starts
after the padded input width. Each row is counted through its first EOS;
subsequent filler slots count as EOS-inactive waste. See the pinned
[Transformers generation guidance](https://huggingface.co/docs/transformers/v4.51.3/llm_tutorial).

Set chunk width in the configuration, keeping `merge_width=1`, FIFO order and
`formation_wait_ms=0`. The experiment runner accepts these widths; intentional
batch-formation waits remain unsupported. Start calibration at width two;
width four requires a separate memory check. A configured width is a maximum,
not proof of actual occupancy. Do not call a width calibrated for the complete
three-GPU study until all three GPUs pass its checks.

Per-row traces retain logical call IDs and a shared physical batch ID, actual
width, input padding, active generated tokens and EOS-inactive slots. Every
planned chunk/merge remains accountable. Measurements retain the batch duration
on each logical row; analysis counts shared generation timers once per batch
and unions execution intervals separately on each host. Width histograms count
physical batches rather than logical rows. Failed batches record all affected
logical IDs and propagate the error; there is no automatic retry or width/cap
reduction. Warmup remains the fixed scalar synthetic call, reported separately;
the first wider batch's initialization cost stays inside complete-job time.

Run through the existing pipeline/experiment runner, then regenerate metrics
and ROUGE-L using `scripts/analyze_run.py`. Compare actual work, output hashes,
quality and occupancy across treatments; greedy batched decoding does not
promise byte-identical text. Older serial document runs use a different local
admission policy and must not be substituted for the new common width-one path.

Local verification:

```bash
.venv/bin/python -m unittest discover -s tests/unit -v
```

Checks cover exact padding/masks (including EOS as pad), EOS filler accounting,
FIFO order and admission bounds, partial and cross-document batches, graph/ID
restoration, trace completeness and retained failures. GPU validation must also
confirm actual widths greater than one, memory peaks, persistent model reuse,
and accepted final summaries under both partitioning policies.
