# Implementation architecture

The project has one Python package. Modules are grouped by responsibility;
numbered experiments do not each need their own implementation folder.

| Area | Responsibility |
|---|---|
| `data` | Prepare source-only workloads from tokenized corpus inputs |
| `summarization` | Summarize chunks in tensor batches, then apply the fixed merge graph |
| `partitioning` | Assign documents under each placement policy and check saved membership |
| `execution` | Run either execution policy on the shared Spark cluster |
| `experiments` | Freeze and execute campaigns; validate evidence for comparisons |
| `measurement` | Derive performance metrics from traces and export quality assessments |

`models.py` defines shared records. `config.py` validates explicit run controls.
`artifacts.py` contains shared JSON and hashing operations, preserving the
separate policies for immutable attempt records and regenerable reports.
Scripts expose these components through the command line. Tests and historical
feasibility diagnostics remain outside the implementation package.

## Execution paths

Document-owned execution keeps a document's chunks and merges on one worker.
Independent-chunk execution distributes source chunks, then shuffles summaries
back into document groups and restores source order before merging. Both use
native Spark resource assignment and the same persistent Qwen backend.
Shared allocation/task checks live under `execution`, separate from the two
policy implementations.

Saved configurations pin the dataset and inference environment. Reports remain
unchanged, and the source-derived merge graph preserves exact token coverage.
Merges use width one. A bounded FIFO queue supplies chunks to one model per GPU
process. Spark chooses which worker executes each partition. Batching and
scheduling controls are explicit in the configuration.
The optional NF4 backend changes weight storage through the shared loader while
retaining FP16 computation and the existing KV cache. It shares token handling
and generation logic with the FP16 path.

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
