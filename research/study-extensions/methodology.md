# Research questions and comparison methodology

Prepared on **2026-10-31**. These are prospective study designs supporting the
[ranked assessment](assessment.md). They are not execution instructions,
compatibility findings, scheduled work, or measurements. No server access,
asset download, environment change, GPU work, or experiment was performed.

## Research questions that add to the proposal

| Question | Comparison that identifies it | Evidence that would limit the conclusion |
|---|---|---|
| RQ-E1: Does local admission change the benefit of document placement? | Equal-count/token-balanced placement × window/rolling admission, using the same document cap and FIFO ready order | A gain only after raising the document cap would not isolate admission semantics. |
| RQ-E2: Does prioritizing a ready dependency path improve full-job completion? | Rolling FIFO versus rolling dependency priority with aging, holding the fixed graph and memory/admission bounds | Faster individual documents with a slower final job would not establish makespan improvement. |
| RQ-E3: When does request composition matter beyond batch width? | Fixed FIFO versus length buckets, then a separate token-budget treatment | Nearly uniform full chunks can leave little padding opportunity; generated lengths remain unknown. |
| RQ-E4: Do the placement conclusions transfer to continuous batching? | Matched application pipeline on the reference and a declared engine bundle; selected within-engine scheduling ablations | A multi-feature backend change cannot isolate the continuous-batching mechanism. |
| RQ-E5: Does compression improve throughput directly or by enabling another operating point? | Common-width FP16/quantized contrasts, followed separately by equal-memory tuned operating points | Different output lengths, quality, or tuning budgets can explain an apparent speedup. |

RQ-E1 and RQ-E2 form a focused scheduling extension. RQ-E3 adds the batching
mechanism. RQ-E4 is a broader backend comparison. RQ-E5 can be a separate format
screen and finalist confirmation, as described below, and need not be folded
into the scheduling matrix. This separation avoids an unbounded
cross-product of every model format, engine, scheduler, width, and chunk size.

## Theoretical performance models

Treat a document as a fixed directed acyclic graph (DAG) of source-chunk and
merge calls. A merge is eligible only when its original children are complete.
Scheduling can change execution order without changing graph edges, prompts,
or logical IDs. Numerical backend changes may still change generated text.

A simplified, unbatched identical-worker lower bound is
`T >= max(W/p, L)`, where `W` is total service work and `L` is the longest
dependency path. An indivisible Spark partition also cannot finish faster than
its own task service demand; native dispatch determines which worker executes
it. Batched service work is schedule-dependent, so summing scalar call times
does not supply a universal
`W` for every batching policy. CPU preparation and communication can add other
critical paths. This bound is explanatory, not a cluster simulator.

Amdahl's relation is also useful: if fraction `f` of baseline wall time is
actually accelerated by factor `s`, the ideal overall speedup is
`1 / ((1-f) + f/s)`. For the illustrative values `f=0.8` and `s=2`, the result
is about 1.67. Neither value was estimated for this project. Do not sum overlapping
driver, Spark, batch, and transfer durations to obtain `f`.

For repeated independent preparation and GPU stages, perfect overlap changes
the steady-state bound from `P+G` toward `max(P,G)`, excluding pipeline fill and
drain. This explains why CPU overlap helps only when preparation is exposed.
It does not establish either stage's duration or a feasible buffering scheme.

No trace replay or simulation was run. A future replay based on scalar service
times could explore scheduling order, but would not validate batching kernels,
memory capacity, or engine performance. Such results would need to remain
explicitly simulated, with sensitivity to prediction error and overhead.

## A bounded scheduling comparison

An illustrative first comparison reuses the proposal's scientific controls:
48 unchanged reports per manifest, low/high variability, fixed source content
within each paired contrast, `K=12`, FP16, 2,048-source-token chunks, greedy
generation with the same 256-token allowance, fixed merge graph, scalar merges,
and fixed chunk-width control. The retained width-four reference motivates a
candidate common width, but does not certify the new admission path's capacity.
These are proposed design values, not an amended frozen specification.

| Factor | Proposed levels |
|---|---|
| Placement | A equal-count; B source-token balanced |
| Admission | Original window; rolling slots |
| Workload profile | Low; high variability |
| GPU allocation | Three for the targeted interaction |
| Common controls | Same width, at most two admitted documents per task, FIFO ready-call order, no intentional formation wait |

This gives **8 conditions**, or **24 runs at three paired repetitions**. The
count excludes future correctness/capacity work, selection, startup treatments,
offline quality scoring, failures, and confirmation repeats. It is not a GPU-hour budget.
All conditions would be new matched observations unless shared inside a new
declared campaign; historical active-campaign runs are not substituted silently.

Adding the same eight conditions at one GPU gives **16 conditions and 48 runs**
at three repetitions, and supplies each configuration's own scaling reference.
Without those baselines, the first matrix answers the three-GPU interaction and
does not establish the extension's strong-scaling efficiency. A moderate-variability
or natural-workload check can be a separately declared confirmation set.

Define the job-time placement contrast for admission method `m` as
`D_m = T(B,m) - T(A,m)`. The interaction is
`I = D_rolling - D_window`, computed within the same workload and repetition.
Negative `I` means rolling admission shifts the runtime contrast toward B;
positive `I` shifts it toward A. Either admission policy can still be slower
in absolute time. Report all four cell runtimes with the interaction.

For RQ-E2, four additional conditions cover rolling dependency priority at
A/B × low/high variability on three GPUs. Reusing the corresponding rolling
FIFO cells within that same campaign gives **12 distinct conditions and 36 runs**
at three repetitions. This is an optional example of a second contrast, not a
requirement to expand the principal study.

### Admission semantics needed for a fair contrast

The rolling treatment admits the next document from its own partition as soon
as a completed document releases a slot. The cap remains two. Required merge
predecessors determine readiness; a global window barrier does not. Calls run
one physical batch at a time on the GPU. Initially batch only chunks and keep
merges scalar. A deterministic FIFO definition covers events that become ready
at the same time.

Dependency priority is a distinct treatment with a predeclared score based on
source-derived graph structure and development-only service estimates. It may
choose a ready merge over unrelated chunks, but never bypasses prerequisites,
changes merge grouping, or migrates live KV state. Aging places a bound on
starvation. Raising the cap or introducing cross-document merge batches would
be separately labeled treatments.

## Additional narrow designs

| Direction | Minimal useful contrasts | Controls and interpretation |
|---|---|---|
| Length/token-budget batching | FIFO width control; length buckets at the same maximum width; buckets plus token budget | Same admission and source/merge graph. Count partial batches and padding. A later larger-width comparison is joint tuning under a fixed memory budget. |
| Continuous batching | Reference backend; one declared continuous-batching engine bundle | Same checkpoint, exact prompt tokens where possible, output/coverage controls, replica count, and memory ceiling. Include request transport and queue time. Add chunked prefill or prefix caching one at a time where controls exist. |
| Batch-aware placement | A/B; scalar estimated cost; batch-aware estimated cost | Same ready scheduler and `K`. Predictors use disjoint development documents; report fit error, assignment differences, and scheduling overhead. |
| CPU overlap | Sequential preparation; bounded overlap at the same CPU-thread budget | Same exact prepared tokens and transfer accounting. Additional CPU cores constitute another resource treatment. |
| Compilation/graphs | Shape buckets alone; buckets plus compilation; graph replay where separately controllable | Same output policy. Include compilation, graph pools, padding, recompilation counts, and setup amortization. |
| Chunking/fan-in | A few predeclared source sizes at fixed width; a separate fan-in comparison | Keep complete coverage. Logical calls and output allowances change, so compare quality/throughput frontiers rather than identical-work speedup. |
| Hybrid distribution | Document ownership; current stage-barrier independent chunks; proposed hybrid | Preserve logical IDs and merge topology; include regrouping, barriers, data transfer, and duplicate checks. |
| Prompt lookup | Ordinary greedy decode; one development-selected lookup setting | No unverified token copying, second model, reduced output cap, or changed prompt. Record acceptance and verification cost by chunk/merge phase. |
| Merge batching | Scalar merges; bounded length-grouped independent merges | Keep chunk treatment fixed. Include merge-batch waiting and the final drain; no cross-document prompt concatenation. |
| Prefix reuse | Disabled; cold-start within-job prefix reuse | Preserve prompts and document set. Measure matched prefix tokens and saved prefill; clear state between declared cold runs. |
| KV quantization | Reference cache; one selected cache recipe at common width | Keep weights fixed initially, and inspect merge quality separately. Equal-memory operating points are a second contrast. |
| Worker-pull | Tuned native Spark; explicit static-ownership control; bounded pull | Same admission and batching; include coordinator cost. No active decoding-state migration. |

These designs are alternatives and mechanism tests. They are not a combined
execution plan or a request to implement every candidate.

### A separate quantization design

A broader format screen could compare FP16, GPTQ-INT4, AWQ, and NF4 on
source-disjoint development reports that include demanding merges. Use the same
common chunk-batch widths first, with equal tuning budgets and the quality rule
below. Record the actual calibration recipe and kernel as part of each
treatment. The current optional FP16/NF4 study remains a narrower comparison;
this theoretical screen does not restore deferred backends.

Select at most one or two finalists before any held-out final comparison.
Confirm finalists against FP16 on the same complete-document workload, keeping
common-width contrasts separate from each format's development-selected
operating point under the same per-device memory budget. Quantizer calibration,
selection, and final evaluation sources are disjoint. Report preparation/loading
cost and quality changes separately from memory savings. FP16 remains eligible.

## Outcomes and accounting

The primary outcome remains complete-job time `T` for `N` accepted complete
documents. Report `N/T` documents/s, source tokens/s, and
`3600N/(pT)` documents per allocated GPU-hour. Allocated time includes idle
workers. Report initialization, loading, compilation, and preparation costs
separately, then declare whether the primary boundary includes them. A warm
treatment does not establish cold-start economics.

Use the following measurements to explain the result without substituting them
for useful throughput:

- Actual model-input and generated tokens, including merges, output-cap hits,
  EOS behavior, and failed/retried work. Report useful and wasted work separately.
- Batch-width distribution, formatted-input padding, inactive EOS slots, and
  live/reserved cache tokens. Configured width is not achieved occupancy.
- Ready-queue depth over time, admission delay, dependency delay, time to first
  ready merge, and time after the last source chunk until final completion.
- Per-worker task tails and active-call intervals. A union of host-observed
  `generate()` intervals is a call-activity proxy, not measured GPU kernel busy
  time, SM occupancy, or process-isolated device utilization.
- Allocated/reserved/device memory peaks and failure records. Memory occupancy
  is not evidence of throughput; a symbolic payload estimate is not a peak.
- CPU preparation, transfer, and serialization time, with overlap represented
  by a timeline rather than added twice into wall time.

A future timeline would distinguish admission, source inference, ready/blocked
merges, and final drain for each worker. A second figure could plot complete
documents per GPU-hour against quality, with each format/engine operating point
identified. No observed timeline or performance plot is supplied by this review.

## Correctness, quality, and selection

Preserve exactly one accepted final summary per source document and every
required logical chunk/merge call. Preserve source hashes and original child
ordering. A scheduler cannot truncate source, bypass merges, reuse completed
summaries across repetitions, or silently reduce width/output limits after a
failure. Retain failed attempts and the predeclared exclusion policy.

Evaluation is automated. Use paired document-level ROUGE-L differences with
output length and cap-hit distributions. ROUGE-L does not establish factual
support, information coverage or coherence, including errors that accumulate
through merges. Human review is outside scope. A shortened output is not an
equivalent-quality improvement by default.

ROUGE-L noninferiority margins, a practically relevant throughput difference,
and the treatment-selection rule remain prospective design decisions. They
cannot be inferred from published speedups or selected after observing final
results. If estimated ROUGE-L uncertainty is too large, report an inconclusive
tradeoff rather than claim noninferiority. Similar ROUGE-L scores do not establish
equivalent factual quality. All conditions can retain FP16 and
the original scheduler as the selected approach.

Use source-disjoint development, selection, and final evaluation sets for
predictors, quantizers, lookup settings, or chosen operating points. Give
candidates comparable tuning budgets. Freeze decisions before final evaluation,
and include a new matched baseline when an environment changes.

## Repetition and limits on inference

Block and randomize treatment order with paired seeds/manifests. Retain the
actual order and distinguish warm/cold treatment boundaries. Three repetitions
are an illustrative minimum matching the proposal, not a guarantee of adequate
power. Report paired differences and all observations; intervals from very few
run pairs have limited precision. GPUs, physical batches, or tokens inside one
run are not independent experimental repetitions.

Low/high variability manifests contain different documents. Matching source
volume and GAO/CRS composition does not isolate a causal effect of CV alone.
Within-manifest scheduler comparisons are stronger than across-profile claims.
Any output-changing treatment requires its own quality and generated-work
accounting, even when greedy decoding is used.

The theory identifies plausible mechanisms and comparisons. It establishes no
installed-library compatibility, actual memory fit, present server condition,
distributed correctness, or measured benefit. Future development decisions
belong in [root TODO.md](../../TODO.md); the existing proposal and active
campaigns remain authoritative for their current scope.
