# Execution contracts

For the normal workflow, start with
[experiment preparation](../guides/prepare-experiment.md) or choose a task in the
[README](../../README.md#start-here). This reference describes the saved inputs,
execution rules and result paths used by those procedures.

## Study identifiers and result storage

| Term | Meaning | Where to find its identity |
|---|---|---|
| Preset | A reusable registry selection, including current designs and historical recipes | The key under `studies` in [configs/studies.toml](../../configs/studies.toml) |
| Prepared study instance | A separate family created by `prepare PRESET` using the current implementation | The printed `PRESET-<UTC timestamp>` identifier and `preparation.json` |
| Frozen campaign | A set of conditions, scientific inputs and executable source with a declared run order | The campaign directory's `plan.json`, `plan.sha256` and hashed `campaign_id` |
| Condition | One workload with its fixed configuration | A condition ID in the plan |
| Run | One planned condition/repetition combination | A `run_id`, such as `r001-s2048-b1`, within its campaign |
| Attempt | One execution of a planned run | `attempts/<run_id>/attempt-0001/`, then increasing attempt numbers for explicit retries |
| Analysis export | Derived observations, tables and figures with the analysis implementation and provenance | A separate export directory and `provenance.json` |

The instance identifier is the argument to `plan`, `resume`, `status`, `collect`
and `analyze`. A campaign directory name such as `input-shape` selects a member
of that instance. The hashed `campaign_id` identifies frozen inputs; it is not
an instance registration or a replacement for the CLI study name. Run IDs need
their campaign and instance context when results from several studies are joined.

Each successful pipeline attempt uses one Spark application containing several
Spark jobs. The project's [complete-job time](measurements.md#timing-and-acceptance)
includes preparation and startup; it does not time a single native Spark job.
See the [Spark glossary](https://spark.apache.org/docs/4.0.1/cluster-overview.html#glossary)
for the distinction between applications, jobs, stages and tasks.

Personal `.env` roots resolve storage without changing the registry. The server
copy is under `REMOTE_STUDIES_ROOT/<study-directory>/`; the local working copy is
under `LOCAL_STUDIES_ROOT/<local-directory>/`. A prepared instance uses its new
identifier for both directory names. Some historical presets deliberately have
different local and server directory names.

Within a local study:

```text
<instance>/
  preparation.json                 # origin and frozen campaign identities
  checks/                          # campaign-bound output-pair declarations
  <campaign>/
    plan.json, plan.sha256          # frozen design and file hashes
    source/, inputs/               # saved implementation and scientific inputs
    attempts/<run_id>/attempt-NNNN/ # requests, logs, status and result artifacts
    reports/                       # derived campaign reports
  control/                         # controller captures, logs and transfer receipts
  bundles/                         # checksum-bound transport archives
  snapshots/<collection-id>/        # separate verified whole-study copies
  evidence -> snapshots/...        # latest whole-study collection pointer
  analysis/<session-id>/            # requested detached-session analysis
```

The checkpoint controller saves per-run evidence before admitting another run.
It updates the working campaign and does not replace the whole-study `evidence`
pointer on every checkpoint. A stopped-study `collect` creates a new snapshot
and changes that pointer only after verification. Existing matching working
campaigns are preserved, so they can be older or newer than the latest snapshot.
See [collection and analysis source selection](../guides/collect-results.md).

Preparation also writes a checksum bundle under `results/prepared-study-bundles/`
and a local registration under `results/study-instances/<instance>.json` in the
checkout. These locations are independent of `LOCAL_STUDIES_ROOT`. Sharing a
result archive alone does not register its instance in another checkout; follow
the [handoff procedure](../guides/prepare-experiment.md#share-a-prepared-instance).

Standalone CLI analysis defaults to a new directory under
`results/study-analysis/<instance>/`, while saved reproduction uses
`results/reproductions/<recipe>/`. Both print the selected paths and save
`workflow.json`. Repeated exports and reproductions need new output directories.
The CLI accepts generated paths under ignored `results/` or `tmp/` within the
checkout, or a separate external directory.

Choose separate personal storage roots when two people prepare the same preset.
Preparation uses a UTC timestamp with microseconds and refuses an existing
destination. It never changes what the original preset name selects. Running an
existing identifier resumes the same resolved campaign; use a new prepared
instance for separate measurements. Locks reject overlapping use of the same
campaign, and all GPU work still follows the shared-pool booking procedure.

Use the [raw-bundle storage rules](../guides/result-bundles.md#store-the-evidence)
for archive backups and the
[retention procedure](../guides/result-exports.md#keep-the-results-used-by-a-publication)
for selecting compact publication records.

## Checkpoint validation

The controller validates new attempts with the campaign's frozen package. For
earlier successful attempts, it hashes every retained attempt file before reusing
a validation receipt. The receipt binds that inventory to the frozen plan,
condition and validator environment. Changed, missing or added files require
full validation again. Frozen source and input checks remain in place.

Receipts live outside the campaign under
`control/validation-cache/<campaign>/`. They contain no replacement measurements.
Deleting them causes full validation on the next check. `last-operation.json`
records cache hits, full-validation counts and time spent hashing or validating.
The controller carries the adapter separately, so older frozen packages can use
it without changing their source files. No additional setting is needed.

Before a stage is declared complete or saved as a reviewed incomplete selection,
the controller performs an uncached campaign audit on both machines. Their
reports must agree with each other and the collected summary. Its audit receipt
is saved under `control/`. Per-run transfer checksums and archive verification
are unchanged. Standalone exports and quality analysis retain full validation.

## Source records

The adapter implements the [pinned GovReport loader's](https://huggingface.co/datasets/launch/gov_report/blob/32feeaede49fed993aef070bc4da09263fd0429a/gov_report.py)
`plain_text` conversion:
GAO Letter sections are omitted while their children are retained; CRS Letters
are retained; GAO recommendation highlights are omitted from references. The
adapter resolves the raw JSONL files at the configured commit, rather than the
upstream script's mutable `main` URLs. Documents are not rewritten after this
canonical conversion. IDs retain their `GAO_`/`CRS_` prefixes.

## Chunk and merge graphs

- Source chunks contain consecutive spans at the configured source-token limit
  (2,048 by default), except the final remainder.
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

## Spark placement and model reuse

Equal-count placement sorts IDs, applies a fixed seeded shuffle, then distributes
documents round-robin across `K` partitions. Token balancing sorts by descending
source-token length, breaks ties by document ID, and greedily assigns to the
least-loaded partition, breaking load ties by partition ID. Each document is
assigned once. Both paths process each partition's documents in the common
input-manifest order.

Policy C (`estimated_compute`) uses frozen scalar chunk/merge cost estimates with
the same native Spark dispatch. It requires a compatible positive held-out screen;
see the [compute-cost guide](../guides/compute-cost.md) for its configuration and validation.

Integer partition keys and an explicit `partitionBy(K, ...)` preserve the saved
mapping. Execution checks each task's actual partition ID and document
multiplicities before inference. Spark chooses the GPU worker; partition IDs are
not GPU ownership. Empty partitions still return records and require no document
inference.

The worker pool first verifies exactly `p` distinct configured GPU allocations.
GPU preflight matches the device name against `runtime.gpu_name` when set, for
example `"RTX PRO 6000 Blackwell"`. Configurations without that setting retain
the RTX 3070 expectation. Every worker must still report one physical GPU and
its UUID; changing the expected name does not establish runtime or capacity
compatibility.

Ordinary Python tasks then initialize one process-owned model per GPU and apply
the configured warm-up rule. Warm mode uses a fixed short synthetic input for
`startup.warmup_calls`; cold mode skips those calls. Warm-up measurements are
saved separately from required document work. Python-worker reuse is enabled,
and subsequent shuffle/inference stages must retain the initialized host, PID,
GPU UUID and model-instance ID, with model-load count one. A mismatch fails.

Submissions use one CPU core and GPU per executor/task, fixed CPU-library thread
limits and a total executor-core limit of `p`. Speculation, dynamic allocation
and automatic task/stage retries are disabled for this controlled path. Unexpected
attempts, changed graphs, missing/duplicate outputs or missing required calls
cannot produce an accepted run. Chunk requests use [tensor batching](../guides/tensor-batching.md).

## Tensor batching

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

With `batching.document_schedule = "streaming"`, chunk batches continue across
report boundaries within each Spark partition. Between chunk calls the worker
merges the reports whose final chunks have just finished. With `merge_width`
above one, a tensor batch can take one ready merge per report, in queue order.
Later merge nodes wait for their predecessors. Partial batches run immediately,
and `max_inflight_documents` is omitted.

Each group is a real two-dimensional tensor passed to one Qwen `generate()`.
Exact formatted token IDs are left padded, with explicit attention masks; no
source or intermediate text is re-tokenized or truncated. Output slicing starts
after the padded input width. Each row is counted through its first EOS;
subsequent filler slots count as EOS-inactive waste. See the pinned
[Transformers generation guidance](https://huggingface.co/docs/transformers/v4.51.3/llm_tutorial).

Set the stage widths in the configuration with FIFO order and
`formation_wait_ms=0`. Fixed windows require `merge_width=1`. The runner does not support intentional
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

## Independent chunks

Set `execution.scheduling_mode = "independent_chunks"` in the pipeline configuration
or an experiment condition. The default remains `document_owned`. Use the same
source manifest, chunk size, fixed merge graphs, GPU count, chunk-stage partition
count and batch treatment in comparisons.

The independent path performs two inference phases through native Spark:

1. Source chunks are numbered in manifest/source order and assigned round-robin
   to `K` physical partitions. `chunk-layout.json` records every destination and
   source-token count. Spark chooses the GPU for each task; a document's chunks
   can execute on several workers. Each partition uses FIFO batches within the
   same configured bound on admitted document fragments.
2. Completed chunk summaries are shuffled to their document's saved merge
   partition. Before inference, each partition checks exact document membership,
   unique consecutive chunk IDs and complete coverage, then restores source
   order and runs the original recursive merge graphs at merge width one.

The document equal-count/token-balanced assignment controls merge placement in
this mode; the independent source-chunk layout uses the common round-robin rule.
It does not pretend that whole-document token balancing distributes individual
chunks. The explicit barrier after the chunk phase and regroup shuffle differ from
local document-owned merging. This is an execution-policy comparison, with all
synchronization, serialization, transfer and merging included in complete-job
time, rather than a claim to isolate only load balancing.

Chunk results are persisted in Spark memory/disk during the application, so
collecting chunk evidence and regrouping reuse the same inference outputs. The
cache is released in `finally`. Recomputed/duplicate logical calls cannot pass
trace completeness. There is no cross-run summary cache and no automatic inference
retry. Each nonempty task must reuse the initialized host/PID/GPU/model instance
across chunk and merge phases.

`partition-results.json` retains both phases, including empty partitions, with
`phase=chunks` or `phase=merges`. Metrics report per-phase task distributions;
combined task statistics describe both phases, rather than `K` whole-document
tasks. LLM-stage timing uses tasks with actual inference work; complete-job time
also includes pass-through finalization for one-chunk documents.

Each chunk has the same logical ID as in document-owned execution. Source
readiness is recorded per document fragment. A merge worker records one
`predecessor_received` event for every chunk summary before dispatching merges.
The consumer's local receipt is a conservative availability observation after
regrouping, not the producer's original output timestamp. Producer events retain
their own clocks, task IDs and output availability; analysis retains receipts and
bounds host clocks with native Spark task launch/finish evidence. No remote
monotonic timestamps are subtracted to invent transfer/dependency latency.

## NF4 weight format

`model.weight_format` selects `fp16` or `nf4`. `model.precision="float16"`
continues to specify computation and unquantized-module precision. Older frozen
configurations without a weight-format field retain their FP16 meaning.
NF4 uses bitsandbytes 0.45.5 with Accelerate 1.6.0, four-bit normal-float weights,
FP16 computation, packed UINT8 storage and no nested/double quantization.
Unconverted layers remain FP16. The model is loaded onto the single Spark-assigned
CUDA GPU; CPU/disk offload and model parallelism are rejected.

Prompt/token handling, greedy decoding, output cap, source coverage, tensor
batch formation and scalar merges use the existing inference path. The KV cache
remains unquantized. Identity records distinguish observed parameter storage,
converted-layer count, computation dtype and the cache dtype policy; they do not
claim a separate measurement of cache tensors. The model footprint field is
Transformers' parameter/buffer accounting. Actual capacity decisions use retained
allocator and sampled device-memory peaks, including the longest merge.

The loader checks converted NF4 layers and physical parameter/buffer placement.
Worker allocation, capacity-proof validation and offline metric rebuilding also
require the corresponding identity evidence. Worker reuse cannot cross weight
formats. Policy C remains FP16-only; this study uses one fixed A or B policy.

These loading controls follow the pinned
[Transformers bitsandbytes API](https://huggingface.co/docs/transformers/v4.51.3/en/quantization/bitsandbytes)
and [bitsandbytes release](https://github.com/bitsandbytes-foundation/bitsandbytes/tree/0.45.5).

## CPU admission screen

The model queues newly ready requests in arrival order, forms chunk batches only
from consecutive queue entries, and keeps merges scalar. Rolling admission
refills a slot after a document completes. The window variant first has to match
the existing batcher's exact call order. Recursive graphs can fail that check
because the existing batcher finishes one report's merge graph before the next.
Such cases cannot establish an effect of admission alone.

Compare physical call membership as well as admission events. Earlier admission
can leave dispatch unchanged. A one-chunk report needs no merge, so early
completion can expose a later report's chunks before another report's merge
becomes ready. An observed change supplies a mechanism to investigate, not a
GPU speedup, capacity proof or quality-preservation result.
Different batch membership can change padding and decoding, so fewer physical
calls alone do not establish higher throughput.

## Shared run programmes

`large-shared` prepares a `shared_run_programme` composition from the
[tracked experiment definitions](../../configs/experiments/large/run-programme.toml).
Conditions merge only when their resolved configurations and manifest bytes
match. The compiler retains each source definition and its condition-to-run
bindings under a hashed `inputs/programme/` record. Existing attempts are never
imported into this new measurement family.

Each numbered experiment references the canonical condition and run IDs.
`plan` shows the unique execution count and each experiment's scope. Analysis
exports one `runs.csv` of physical measurements and an `experiment-runs.csv`
mapping comparisons to those measurements. Reuse does not create additional
timing repetitions or independent workload samples. Frozen campaign validation
checks the programme record as part of its input hashes.

Use `prepare large-shared` through the normal study workflow. Its component
files remain ordinary campaign specifications for explicitly selected standalone
studies. The shared programme has its own randomized order; source-specification
seeds apply only to standalone preparation.

## Campaign specifications

A condition identifies its workload manifest. It can override GPU count and
partition settings, including partition count, policy and scheduling mode.
Inference overrides include chunk width, fixed report-window size
(`max_inflight_documents`), source chunk limit (`chunk_source_tokens`) and
weight format (`weight_format`: `fp16` or `nf4`). An `admission_window`
comparison holds the manifest, assignments and other controls fixed and pairs
each larger window with the smallest window in the same timing repetition.
A `document_streaming` comparison instead pairs one stream with one fixed-window
baseline. Set `document_schedule = "streaming"` for the streaming condition.
A `historical_document_streaming` comparison schedules only the three stream
timings. Its `historical_baseline` file supplies the saved fixed-window timings
and reference output. The runner checks matching controls and assignments,
then retains the reference along with the measurement plan.
Calibration and evaluation sources remain disjoint. See the
[quantization guide](../guides/quantization.md).

For policy C, provide top-level `compute_cost_model` and `compute_cost_screen`
paths and set the condition policy to `estimated_compute`. The runner retains
both artifacts and embeds them only in C configurations. See the
[compute-cost guide](../guides/compute-cost.md) for its scalar controls and compatibility
checks. A/B/C conditions with otherwise identical controls share paired blocks.

Purposes are `development_correctness`, `calibration`, and `benchmark`.
Calibration campaigns use calibration manifests. Benchmarks require at least
three repetitions, a `calibration_manifest`, and named predeclared
`exclusion_rules`. Calibration and evaluation source hashes must be disjoint.
Conditions must be distinct; repetitions express repeated measurements rather
than duplicate labels for the same condition.

Freezing reads manifest metadata only: it does not load a tokenizer/model,
download data, or submit jobs. It validates document IDs/counts, statistics and
dataset/tokenizer pins, resolves configurations, derives expected assignments
using the production partitioners, and copies the actual package, launcher
scripts and lockfile. Every executable/input file and the plan have SHA-256
checksums. Git commit and dirty-state metadata are retained when available;
source hashes identify the exact executable bytes even in a dirty checkout.

`plan.json` records the immutable order. Each repetition shuffles blocks of
conditions with the same workload, `p`, `K` and inference controls; A/B order is
also shuffled inside each block. The run-order seed does not change workload or
partitioning seeds. Reusing the same manifest, policy, seed and `K` across worker
counts produces one shared expected assignment. It never pins partitions to
particular GPUs; native Spark still chooses destinations.

An optional top-level `stage_order` lists ordered campaign stage labels, distinct
from native Spark stages. When present, every condition supplies a `stage`, and
each matched policy block must belong to one stage. The runner randomizes blocks
and policy order within each stage's repetitions, then advances to the next
stage. Without stages, the existing whole-campaign randomization applies. The
[historical principal campaign](../guides/principal-campaign.md#reproduce-retained-results)
uses stages to share scalar controls across sequential studies without submitting
them twice. The current `large-principal` specification has no `stage_order`;
its whole-campaign order is frozen together.
