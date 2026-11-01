# Fixed chunk and merge workflow

`workflow.summarize_document` takes one complete `TokenizedDocument`, plans its
work before generation, summarizes every source chunk, and returns one final
summary plus chunk results and the merge graph. It uses the same components that
the document-owned and independent-chunk Spark paths share.

## Content and graph contracts

- Source chunks contain consecutive 2,048-token spans, except the final remainder.
  IDs are `(document_id, chunk_id)` with chunk IDs starting at zero. No source
  token is dropped, duplicated, overlapped or moved to a different document.
- The pinned chat template supplies a fixed user/assistant wrapper around exact
  content token IDs. Source chunks are never decoded and re-encoded. This also
  preserves byte-BPE tokens that split a Unicode character at a chunk boundary.
- Chunk/merge output retains exact non-special generated token IDs. Merges join
  these payloads in source order with fixed separator token IDs. They do not
  tokenize decoded intermediate summary text again. EOS/special control tokens
  are excluded from content; generated-token accounting includes the first EOS
  and excludes later filler.
- Each child contributes at most 256 content tokens. Fan-in is derived from the
  smaller of the 32,000-token merge payload cap and available model context after
  wrapper/output allowances. With the pinned tokenizer this gives fan-in 124,
  a 57-token merge wrapper, and a one-token separator. Singleton groups carry
  forward. Recursive nodes are fixed from source chunk count, not output lengths.
- Every request is checked before inference. Context overflow and oversized
  payloads fail, as do invalid/missing/duplicate/mixed IDs, empty summaries and
  inconsistent plans. Inputs are not truncated and the graph is not reduced to
  fit a request. A one-chunk document needs no extra merge call.

## Local planning and tests

Jinja2 is pinned explicitly because CPU-side chat-template rendering requires it.
Install the data extra to plan graphs without Torch or a GPU:

```bash
uv sync --frozen --extra data
.venv/bin/python -m unittest discover -s tests/unit -v
HF_HUB_CACHE="$PWD/data/raw/huggingface" .venv/bin/python scripts/plan_workloads.py \
  --manifest data/processed/govreport/workloads-development/high.json \
  --output data/processed/workflow-plans/high.json
```

The example uses the development tokenizer cache in this checkout; omit the
`HF_HUB_CACHE` override when using the standard Hub cache. The planning command
requires cached pinned tokenizer assets. It records
manifest/config identities, complete graph nodes/predecessors and expected chunk
and merge call counts. It never loads model weights. Keep plans and source
manifests fixed across matched comparisons.

## Real GPU validation

Use the inference runtime on an idle, booked GPU host. The pinned model assets
and GovReport files must already be cached. Set `worker_environment` to the
installed worker environment as in the [runtime guide](runtime.md), and run on
each configured host:

```bash
"$worker_environment/bin/python" tests/integration/check_document_workflow.py \
  --config configs/local-two-gpu.toml \
  --manifest /absolute/path/to/calibration.json \
  --output /absolute/path/to/new-workflow-check.json
```

The diagnostic completes two unchanged calibration documents and a predeclared
two-level merge. It verifies required calls and final IDs, checks one model load
across documents/chunks/merges, and requires the ownership lease to reject a
second process.

The final capacity-only call uses a synthetic 32,000-token payload and forces
256 output tokens. It is labeled separately from natural-EOS document processing
and does not supply a performance measurement. Reports contain the plans and
final summaries, with per-call tokens/EOS/cap flags, model identity/load count
and GPU memory high-water marks. Output paths must be new.

`get_worker_summarizer` reuses one process-owned FP16 Qwen replica and refuses
inference-setting changes while it exists. `close_worker_summarizer` releases it.
No completed summary or request KV state is reused across documents; model
weights and the allocator remain warm between calls. Failures/OOMs propagate;
batches and output caps are never silently reduced.

This block validates persistence within a GPU process. See [Spark execution](spark-execution.md)
for partition placement and verified reuse across successive Spark tasks/stages.
