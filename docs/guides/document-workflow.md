# Validate the chunk and merge workflow

The [execution reference](../reference/execution.md#chunk-and-merge-graphs)
defines token coverage and the fixed merge graph. Use these checks after changing
shared chunking, prompting or merge code.

## Local planning and tests

Complete [local installation](install.md), then run the planner from the
repository root without Torch or a GPU. Use [development checks](development.md)
for the associated unit tests:

```bash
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

Use an idle, booked GPU host with pinned model assets and GovReport files cached.
Follow [runtime setup](runtime.md#select-frozen-inputs) to select `run_config`,
set `PYTHONPATH` and install `worker_environment`. On each configured host, run
the diagnostic from the tooling checkout's repository root. Integration scripts
are not included in the frozen source; `PYTHONPATH` selects its saved package.

```bash
"$worker_environment/bin/python" tests/integration/check_document_workflow.py \
  --config "$run_config" \
  --manifest /absolute/path/to/calibration.json \
  --output /absolute/path/to/new-workflow-check.json
```

The diagnostic completes two unchanged calibration documents and a predeclared
two-level merge. It verifies required calls and final IDs, checks one model load
across documents/chunks/merges, and requires the ownership lease to reject a
second process.

The final capacity-only call uses a synthetic payload at `merge.max_source_tokens`
and forces the configured `generation.max_new_tokens` output budget.
It is labeled separately from natural-EOS document processing
and does not supply a performance measurement. Reports contain the plans and
final summaries, with per-call tokens/EOS/cap flags, model identity/load count
and GPU memory high-water marks. Output paths must be new.

For partition placement and reuse across Spark tasks, run the
[Spark execution check](spark-execution.md#verification).
