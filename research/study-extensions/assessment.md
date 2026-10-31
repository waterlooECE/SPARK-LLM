# Ranked extensions for Spark LLM summarization

Research date: **2026-10-31**. This is a theoretical literature review and a
ranking of research directions. It does not establish a throughput improvement,
memory capacity, or compatibility with an installed runtime. No ecetesla host,
Spark service, remote filesystem, GPU, or running experiment was contacted.

The strongest proposed extension is to study **how document placement, the
supply of ready chunk/merge requests, and GPU batching interact under a fixed
memory budget**. Begin with bounded rolling document admission and a separate
request-order ablation. Consider token-aware batching next, followed by a
continuous-batching engine as a broader system comparison. Keep quantization as
an independent memory-versus-throughput study with its own quality assessment.

The [methodology](methodology.md) specifies research questions, controls, and
bounded comparison examples. The [source register](sources.md) distinguishes
papers, official documentation, inspection depth, and limits of transfer. The
[search record](search-log.md) bounds the coverage of this review.

## Project baseline and constraints

These facts come from repository documents, not a new inventory of the machines.

| Item | Documented baseline and implication |
|---|---|
| GPU pool | Three matching RTX 3070 GPUs, 8 GiB each, on separate hosts. The 24 GiB total is distributed capacity; it is not a shared 24 GiB address space. |
| Model | Pinned Qwen2.5-1.5B-Instruct, one persistent complete FP16 replica per GPU. Preserve this reference when comparing a changed execution method. |
| Workload | Unchanged GovReport documents, 2,048-source-token chunks, natural EOS, at most 256 generated tokens per logical call, fixed ordered recursive merges. |
| Local scheduling | Fixed tensor batches; two admitted documents per window. All window chunks finish before scalar document merges; the next window waits for those merges. |
| Distributed scheduling | Spark dynamically dispatches document partitions. The retained main partition count is 12, with one to three GPUs. Native scheduling is already dynamic. |
| Retained batch setting | Width four has historical capacity evidence in the consolidated proposal. This does not establish a capacity for any extension or runtime. |
| Network, CPU, RAM | This review makes no assumption about bandwidth, available cores, host memory, or spare capacity. No topology or availability check was performed. |
| Scientific boundary | The active experiments and retained source/configuration/result bytes remain unchanged. Extensions would be separate studies, not alterations to the current campaign. |

Local sources: [proposal](../../docs/proposal/proposal.md),
[cluster description](../../docs/cluster.md),
[batching semantics](../../docs/guides/tensor-batching.md), and
[independent-chunk semantics](../../docs/guides/independent-chunks.md).
The proposal already includes placement, batching, independent chunks,
compute-aware placement, size/scaling studies, and optional quantization.
Those are foundations to extend, not new contributions introduced by this review.

### A theoretical memory model

For a conventional uncompressed KV cache, its payload can be approximated by

`M_KV = 2 × layers × KV_heads × head_dimension × bytes_per_element × sum(live_tokens)`.

The factor two accounts for keys and values. The public Qwen configuration
lists 28 layers, two KV heads, hidden width 1,536, and 12 query heads, giving a
head dimension of 128. With two-byte cache elements, this is **28 KiB per live
token**. These architecture values were read from the public configuration,
not verified against the frozen local checkpoint; see
[S22](sources.md#s22-qwen-architecture).

| Illustrative payload calculation | Derived size |
|---|---:|
| Nominal 1.5 billion parameters at two bytes each | About 2.79 GiB of weights |
| Same nominal parameter count at four bits each | About 0.70 GiB before metadata and unconverted modules |
| One cache with 2,048 input plus 256 generated tokens | About 0.0615 GiB |
| Four such caches | About 0.246 GiB |
| One cache with 32,768 total tokens | 0.875 GiB |

The chunk examples omit chat/prompt tokens. These are arithmetic illustrations,
not measured footprints or maximum batch sizes. They omit activations, attention
workspace, logits, allocator reservations, padding, graph pools, runtime state,
and quantization metadata. Some implementations allocate cache for padded or
reserved lengths rather than the actual live-token sum. Long merge prefills
also have different temporary-memory demands from short chunk calls.

Two implications follow as hypotheses. First, weight compression may recover
more payload memory than cache compression for a small batch of short chunks.
Second, long merges or much larger concurrency can change that balance. Neither
inference establishes the actual limiting allocation. Increasing admission on
the CPU does not require keeping every admitted request's KV state on the GPU.

## Ranking and how to interpret it

This is an **investigation-priority ranking**, not a predicted speed ranking.
It weighs connection to the existing research question, an identifiable
throughput mechanism, value under a small per-device memory budget, and
conceptual implementation/experimental scope. Effort is a design judgment,
not the result of a dependency or compatibility audit. Adjacent ranks are
uncertain and can change when future evidence identifies the limiting phase.
Existing implementation receives no preference simply because it exists.

| Rank | Candidate | Potential throughput mechanism | Added scientific value | Conceptual scope |
|---:|---|---|---|---|
| 0 | Retain the FP16/native-Spark reference | Establishes the comparison and can remain the selected approach | Required reference, including an outcome where extensions do not help | Existing study |
| 1 | Bounded rolling admission and dependency-aware request ordering | Refill document slots without a whole-window barrier; separately prioritize ready work on completion paths | Tests whether local readiness changes the value of distributed balancing | Moderate; no new model or server required by the design |
| 2 | Token-budget and length-aware batching | Reduce padded work and control live-token demand rather than only request count | Connects batch composition with memory and whole-document completion | Moderate; expected benefit is limited when chunk lengths are already uniform |
| 3 | Continuous batching with paged KV management | Replace finished decode requests during generation; reduce reservation/fragmentation waste | Tests whether the placement conclusions survive a changed inference engine | High; backend and orchestration comparison |
| 4 | Joint placement and batching cost model | Balance estimated batch service demand, merge depth, and ready supply | Goes beyond input-token totals and scalar per-document estimates | Moderate to high; requires careful prediction controls |
| 5 | Weight quantization as a capacity-versus-speed study | Lower weight storage/traffic may permit more concurrency or faster kernels | Measures interaction between compression, scheduling, and quality | Moderate to high; separate common-width and tuned operating-point comparisons |
| 6 | Bounded CPU preparation and transfer overlap | Hide exposed input preparation and host-to-device transfer behind GPU work | Identifies when host orchestration limits small-model throughput | Moderate; CPU/RAM availability is unspecified |
| 7 | Shape buckets, compilation, and CUDA graphs | Reduce repeated Python/framework/kernel-launch overhead | Separates launch cost from padding and GPU service time | Moderate to high; compilation and reserved-memory costs matter |
| 8 | Chunk-size and merge-fan-in quality/throughput frontier | Change the number and size of source and merge calls | Studies application design rather than scheduling alone | Moderate; changes logical work and quality |
| 9 | Hybrid document/chunk distribution with earlier ready merges | Use finer distribution only where long documents create tails | Measures the tradeoff between balance, movement, and dependencies | High; existing independent-chunk path is an essential comparator |
| 10 | Prompt-lookup speculative decoding | Verify copied prompt continuations in blocks, without a second model | A task-specific decode hypothesis for source-grounded summaries | Moderate; acceptance and batching interactions are unknown |
| 11 | Cross-document merge batching | Batch independent ready merges instead of always running them individually | Exposes whether the final reduction phase limits job completion | Moderate; variable and long merge contexts increase memory risk |
| 12 | Exact prefix-KV reuse | Reuse computation for genuinely identical prompt prefixes | Measures the benefit ceiling when documents share little text | Moderate; likely small opportunity with short common instructions |
| 13 | KV-cache quantization | Reduce cache storage/traffic for long contexts or higher concurrency | Separates weight memory from context-state memory | High; added numerical and quality factors |
| 14 | Bounded document worker-pull | Redistribute not-yet-admitted documents after residual tails appear | Tests whether application scheduling adds to tuned native Spark | High; native dynamic dispatch is already a strong comparator |

### 1. Bounded rolling admission and dependency-aware ordering

Replace a window that drains completely with slots that are replenished when
each document completes. Retain a fixed cap, initially the same two documents,
and admit from the same partition in the same document order. A single GPU
still executes one physical inference batch at a time. Rolling admission
changes the ready queue; it does not imply concurrent GPU calls or continuous
batching within a `generate()` call.

Separate this from a second treatment that orders ready calls by estimated
remaining document path, merge readiness, or age. A merge starts only after
its prescribed children finish. The graph, source order, and logical requests
remain fixed. An aging rule limits starvation. Compare FIFO rolling admission
with rolling admission plus dependency priority to identify which change matters.

[Parrot](https://www.usenix.org/conference/osdi24/presentation/lin-chaofan)
provides prior work on application-level dependencies; this is not a new general
idea. The project-specific question concerns fixed-memory replicas and Spark
placement. A priority policy can also hurt throughput by dispatching a long
merge while many chunk requests could form a full batch. The result may favor
FIFO or the original window. Do not increase admission and attribute the result
solely to request ordering. [S04](sources.md#s04-parrot)

### 2. Token-budget and length-aware batching

Compare FIFO fixed-width batches with bounded length buckets, then separately
add a token-budget admission rule. Use exact formatted input lengths and reserve
for the unchanged output cap. A rectangular batch with `B` inputs of lengths
`s_i` has input-slot efficiency `sum(s_i)/(B × max(s_i))`; this is a padding
description, not GPU utilization or a full compute model.

Most complete source chunks already have 2,048 source tokens, so sorting them
cannot remove much padding. Opportunities lie in terminal chunks, merge inputs,
and EOS variation. Output lengths are unknown before generation: any predictor
uses disjoint development data, and a wrong prediction cannot shorten an output
or silently drop a request. Within a fixed tensor call, grouping similar inputs
does not eliminate EOS-inactive slots.

[S³](https://proceedings.neurips.cc/paper_files/paper/2023/hash/3a13be0c5dae69e0f08065f113fb10b8-Abstract-Conference.html)
motivates length prediction; [BlendServe](https://arxiv.org/html/2411.16102v2)
motivates resource-aware offline ordering. Neither establishes a benefit for
these mostly uniform chunk prompts. Token count alone is also insufficient to
bound prefill workspace. [S05](sources.md#s05-blendserve),
[S07](sources.md#s07-s3)

### 3. Continuous batching and paged KV management

Consider a persistent engine per GPU, with Spark supplying a bounded queue of
requests and restoring results by logical ID. An iteration-level scheduler can
replace completed requests while others decode. Paged cache allocation addresses
a different issue: storing growing request state without reserving a maximum
contiguous buffer for every request. The mechanisms can be combined, but their
effects should be distinguished where an engine exposes suitable controls.

[Orca](https://www.usenix.org/conference/osdi22/presentation/yu) and
[PagedAttention](https://arxiv.org/abs/2309.06180) establish these mechanisms.
Long merge prefills might interfere with existing decodes; chunked prefill is
a further scheduling option motivated by
[Sarathi-Serve](https://www.usenix.org/conference/osdi24/presentation/agrawal).
Splitting one prompt's prefill across iterations preserves that request's
context; it is different from changing the application's source chunk size.

Keep every engine within the same per-GPU memory budget and include queue,
serialization, startup, and final merge completion. No additional GPU, remote
serving facility, or shared 24 GiB cache is assumed. A backend replacement can
change kernels and numerics, so without isolating ablations the conclusion is
about a deployment bundle. No engine release is declared compatible here.
[S01–S03](sources.md#s01-orca)

### 4. Joint placement and batching cost model

The existing compute-aware policy estimates document demand. Extend the
question to whether a partition's request mix supports efficient batches:
source tokens alone do not encode terminal-chunk padding, merge depth, or the
periods with few ready requests. Compare equal-count and token-balanced
placement with a scalar cost estimate and a batch-aware estimate.

A candidate objective minimizes predicted maximum partition service demand,
with a separately declared penalty for poor ready supply or padded work.
Parameters and output-length estimates come only from disjoint development
data. Actual evaluation outputs are unavailable to the predictor. Scalar costs
can fail to add because batching makes a request's marginal cost depend on its
neighbors. Report prediction error and policy regret as well as runtime.

This adapts the offline scheduling motivation in
[BlendServe](https://arxiv.org/html/2411.16102v2); it does not claim invention of
resource-aware batching. Limit the model to a few interpretable features before
considering learned predictors. [S05](sources.md#s05-blendserve)

### 5. Weight quantization and the operating point it enables

The current [proposal](../../docs/proposal/proposal.md) includes an optional
FP16/NF4 comparison. A broader theoretical candidate set adds GPTQ-INT4 and AWQ;
this review does not restore deferred implementation or expand that commitment.
Their separate calibration and numerical choices are described in
[S25–S27](sources.md#s25-gptq-awq-and-nf4). A common-width comparison asks
what a format/kernel change does. A second, separately labeled comparison asks
which complete system performs best when each format chooses its batch width
under the same memory and tuning budget.

Compression does not automatically accelerate a call, quantize its cache, or
preserve summary quality. Qwen's published exact-model benchmark even reports
some smaller-memory formats running slower than its BF16 reference; it uses an
A100 and a different generation regime. Long-context quantization studies also
show task-dependent losses. Measure reference overlap, source coverage and
generated work. These automated checks do not establish factual support or
merge coherence. [S16](sources.md#s16-quantization-tradeoffs),
[S17](sources.md#s17-long-context-quantization),
[S23](sources.md#s23-qwen-speed-benchmark)

### 6. CPU preparation and transfer overlap

Use a bounded producer queue to prepare the next batch while the GPU processes
the current one. Preserve the existing canonical tokenization and exact token
IDs. This extends the documented driver-side preparation path; it does not
assume that tokenization is currently repeated on every worker. Initially keep
the same CPU-thread budget so that overlap is distinguishable from extra cores.

PyTorch documents conditions for asynchronous transfers and warns that pinning
memory synchronously can itself cost time. A nonblocking call is not proof of
useful overlap. This direction rises in priority only if host preparation is
exposed on the critical path; no such diagnosis was performed here.
[S19](sources.md#s19-pytorch-transfers)

### 7. Compilation, CUDA graphs, and shape buckets

Repeated small-model decode steps may expose launch overhead. Consider a small
set of input/batch shapes, static cache allocations, compilation, and then graph
replay as separate interventions. Compare buckets without compilation first,
because extra padding is itself a changed treatment.

Official guidance describes shape-related recompilation, initialization cost,
and launch reduction. Static reservations and graph pools can consume memory
that would otherwise serve requests. Separate chunk and merge shapes rather
than reserving every chunk at a maximum merge context. Report the number of jobs
needed to amortize setup, alongside warm throughput. Existing SDPA is already
an attention optimization; a different named attention package is not evidence
of an incremental gain. [S18](sources.md#s18-transformers-optimization),
[S20](sources.md#s20-cuda-graphs), [S09](sources.md#s09-flashattention)

### 8. Chunk size and merge fan-in as an application frontier

Larger source chunks can reduce logical calls while increasing per-call prefill
work and memory. Smaller chunks create more independent work and more merge
demand. Altering fan-in changes graph depth and intermediate information loss.
Study a short predeclared set, keeping complete source coverage and a common
quality rule. The existing
[chunk-size guide](../../docs/guides/chunk-size-batching.md) supplies context.

Compare chunk size at a common batch width first. Treat jointly tuned size and
batch width as a separate operating-point comparison. Equal `batch × chunk_size`
does not imply equal computation, output allowance, or summary quality.
[SummN](https://aclanthology.org/2022.acl-long.112/) and
[LLM×MapReduce](https://aclanthology.org/2025.acl-long.1341/) are prior work on
multistage long-input processing, including information lost at chunk boundaries.
This question changes application work, so it cannot be presented as a pure
scheduler speedup. [S14–S15](sources.md#s14-summn)

### 9. Hybrid distribution and earlier ready merges

Keep short documents owned by one worker while making selected long documents'
not-yet-started chunks distributable. Move completed summaries, not live decoding
state, and release each original merge only when all required children arrive.
The proposed hybrid is a system change; a document must retain exactly one
authoritative owner for its merge graph and final output.

Compare with both document ownership and the existing independent-chunk path,
whose whole-stage barrier and regroup shuffle are already documented. More tasks
can improve balance while weakening batch supply or increasing communication.
BatchGen's event-driven sequence model offers related ideas, but its H20/H200
and large-MoE experiments do not establish performance for a small dense model
on three GPUs. Do not assume its live-state migration is inexpensive here.
[S06](sources.md#s06-batchgen), [S21](sources.md#s21-spark-scheduling)

### 10. Prompt-lookup speculative decoding

Propose draft continuations from n-grams already in the source prompt and verify
them with the target model. This avoids a second model's weights and cache.
Official Transformers guidance identifies input-grounded tasks such as
summarization as a use case. The hypothesis is stronger for copied names and
phrases than for heavily paraphrased summaries or later merge stages.

Measure accepted tokens per verification, rejected work, and full-job time.
Correct target verification preserves the intended decoding rule; copying
unverified source phrases does not. Algorithmic exactness does not promise
byte-identical results across numerical backends. Conventional small-model
drafting is a separate, lower-priority option because the target is already
small and a second model consumes scarce memory.
[S10](sources.md#s10-speculative-decoding),
[S18](sources.md#s18-transformers-optimization)

### 11. Cross-document merge batching

Batch independent ready merges of similar lengths while preserving each
document's original child order and merge graph. Batching here does not mean
concatenating unrelated documents into a single prompt. Compare scalar and
batched merges at fixed chunk settings, and account for waiting to collect a
merge batch. Long contexts and a nearly drained job can limit the opportunity.
This is an extrapolation from batching mechanisms, not a published result on
our recursive summarization workflow. [S01](sources.md#s01-orca)

### 12. Exact prefix-KV reuse

Reuse only cache state for identical token prefixes, including positions and
other required model state. SGLang provides a prefix-tree approach. Different
reports and their generated merge inputs generally diverge after common
instructions, so the reusable fraction may be small. Cache lookup, routing, and
reserved memory can outweigh the saved prefill.

Keep cache state local to each replica and declare whether it is cold or
reused within a job. Reusing complete summaries across repetitions would change
the scientific work and is excluded. Do not lengthen a common prompt merely to
manufacture cache reuse. [S08](sources.md#s08-sglang)

### 13. KV-cache quantization

KIVI and TurboQuant motivate compression of context state rather than weights.
This becomes more relevant with long merges or high concurrency; the short-chunk
payload calculation above explains its lower initial priority. Quantization
can introduce conversion costs, residual buffers, and quality changes. Test
weights and cache as separate factors before considering a combination.

The recent TurboQuant discussion also has contrary primary evidence from the
DRIVE/EDEN authors. It should be treated as an unresolved comparison of recipes
and conditions, not a universal lossless-speed claim. This review does not
adjudicate priority claims or select a cache quantizer.
[S11–S13](sources.md#s11-kivi)

### 14. Worker-pull after tuned native scheduling

An application coordinator could assign the next not-yet-admitted document to
a worker that becomes free. Compare against the best declared native-Spark
partition-granularity control, not only permanent static ownership. Keep
admission, batching, model reuse, and GPU allocation matched. Coordination,
polling, duplicate suppression, and failure handling are real system costs.
Do not equate more Spark partitions with token-level continuous batching.
This direction remains conditional in the proposal and adds little scientific
value unless residual document tails survive the simpler controls.
[S21](sources.md#s21-spark-scheduling)

## Lower-priority directions and their constraints

| Direction | Why it is not an initial recommendation |
|---|---|
| Prefill/decode disaggregation | Splitting only three GPUs creates coarse resource ratios and requires moving KV state. DistServe targets latency-constrained serving; offline makespan can favor colocated replicas. This is an objective and resource argument, not a compatibility finding. [S24](sources.md#s24-distserve), [S05](sources.md#s05-blendserve) |
| Tensor/pipeline parallelism for the same 1.5B model | The documented baseline already holds a full replica on each device. Model sharding adds communication and reduces the number of independent replicas. No fast inter-host link is assumed, so there is no theoretical reason here to make sharding the first throughput intervention. |
| CPU/disk offload to fit a much larger model | Adds transfer and resource factors and changes the model-quality question. Consider it only as a separately scoped capacity study, without assuming host-memory or link availability. |
| Attention eviction, source pruning, retrieval-only summaries, or shorter output caps | Can reduce work by changing information access or output content. They need a separate quality/coverage study and cannot be reported as faster execution of identical logical work. |
| Newer numerical formats or specialized kernels as an end in themselves | A format name or published speedup does not establish suitable arithmetic, an available implementation, or a benefit. No installation, architecture-support matrix, or compatibility evaluation was performed. |
| A fourth/heterogeneous GPU or retraining | Changes the documented resource or fixed-checkpoint budget. These remain separate scope choices. |

## Recommended proposal framing

A possible extension title is **Memory-bounded, dependency-aware scheduling for
distributed long-document LLM summarization**. The contribution would be a
controlled account of where throughput is lost and which scheduling layer can
recover it: document placement, local ready-request scheduling, or engine-level
batching. An outcome where native Spark and fixed batching remain competitive
would still answer the question.

The initial emphasis is ranks 1 and 2. Rank 3 supplies the stronger systems
comparison if the intended scope includes a backend change. Rank 4 is the more
algorithmic direction. Rank 5 is the distinct compression/quality direction.
These alternatives need not all enter one factorial experiment.

Parrot, BlendServe, SGLang, and BatchGen already study related dependencies,
batching, caching, and offline execution. The reviewed evidence leaves a narrower
question about their mechanisms in a small-replica Spark chunk/merge workload.
This search does not establish that the combination is novel. A publication
claim would require a broader related-work review.

This document proposes research choices, not a new development backlog or a
change to the promised principal matrix. Existing implementation and execution
gates remain in [root TODO.md](../../TODO.md). No speedup forecast or GPU-hour
estimate is justified by this theoretical review.
