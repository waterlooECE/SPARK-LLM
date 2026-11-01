# Implementation architecture

The implementation is one Python package, organized by responsibility.
Experiments use the shared modules listed below.

| Area | Responsibility |
|---|---|
| `data` | Prepare source-only workloads from tokenized corpus inputs |
| `summarization` | Summarize chunks in tensor batches, then apply the fixed merge graph |
| `partitioning` | Assign documents under each placement policy and check saved membership |
| `execution` | Run either execution policy on the shared Spark cluster |
| `experiments` | Freeze and execute campaigns; validate evidence for comparisons |
| `measurement` | Derive performance metrics from traces and export quality assessments |

`models.py` defines shared records, and `config.py` validates run controls.
`artifacts.py` handles record storage and source snapshots. Attempt records are
immutable, while reports can be regenerated from the saved evidence.

Workload selection and workload-family construction share source-record and
manifest validation in `data/workload_manifest.py`.

Scripts provide command-line access to these components. Tests and historical
feasibility diagnostics are kept outside the implementation package.

## Execution paths

Document-owned execution keeps a document's chunks and merges on one worker.
Independent-chunk execution distributes source chunks, then shuffles summaries
back into document groups and restores source order before merging. Both use
native Spark resource assignment and the same persistent Qwen backend.
Shared allocation/task checks live under `execution`, separate from the two
policy implementations.

Saved configurations pin the dataset and inference environment. Source reports
remain unchanged, and the merge graph is derived from the source chunks so that
every chunk is included. Merges use width one. Each GPU process has one model,
fed by a bounded FIFO queue of chunks. Spark chooses which worker executes each
partition; configuration files specify the batching and scheduling controls.

Optional NF4 inference uses the shared model loader with FP16 computation and
the existing unquantized KV cache. Loading checks packed weights and converted
layers, with all model tensors on the assigned GPU. FP16 and NF4 use the same
token handling and generation logic. See the
[quantization guide](guides/quantization.md).

## Experiment code

The `experiments` package runs campaigns and analyzes their evidence. Calibration
uses the same cost model as policy C in `partitioning`. Each experiment selects
the required components from the package areas above, so it does not need a
separate inference or Spark implementation.

Folder moves change Python imports and source-snapshot hashes. Old frozen
campaigns retain their saved source and are not rewritten. New campaigns must
be frozen from the current checkout. Source archives are tested without an
installed project package so workers can import all nested packages.

Detailed commands are linked from [experiments](experiments.md) and the README.
