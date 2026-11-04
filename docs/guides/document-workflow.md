# Validate the chunk and merge workflow

The [execution reference](../reference/execution.md#chunk-and-merge-graphs)
defines token coverage and the fixed merge graph. Use these checks after changing
shared chunking, prompting or merge code.

## Local planning and tests

Jinja2 is pinned explicitly because CPU-side chat-template rendering requires it.
Use the pinned development environment to plan graphs and run checks without
Torch or a GPU:

```bash
make setup
make test
.venv/bin/python scripts/plan_workloads.py \
  --manifest data/processed/workloads-development/high.json \
  --output data/processed/workflow-plans/high.json
```

The planning command requires the pinned tokenizer assets cached during
[data preparation](data-preparation.md). It records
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

For partition placement and reuse across Spark tasks, run the
[Spark execution check](spark-execution.md#verification).
