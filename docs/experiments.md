# Experiments and study narrative

The study asks when source-token balancing improves completed-document throughput
beyond native Spark scheduling. Worker traces show whether unequal task demand
leaves a final-worker tail. Batching tests a different limit: the rate of local
GPU inference. Memory capacity and merge dependencies can restrict its benefit.
We establish the FP16 baseline before testing changes that address an observed
limit. The expectations below are hypotheses.
The [original](proposal/proposal.md) and [revised](proposal/proposalv10.md)
proposals define the core study; chunk-size and quantization studies are optional.

The experiment runner and comparison modules share one pipeline. A campaign
specification selects treatments without copying the inference code. Frozen
campaigns retain exact inputs and source snapshots. Their plans fix the run order,
and every attempt keeps its evidence. See the
[operating sequence](guides/reproducing-experiments.md) for deployment and commands.

## Controls with different meanings

| Control | Meaning | Effect to investigate |
|---|---|---|
| Document-length variability | Spread of whole-report lengths in a workload | Unequal task demand and final-worker tails |
| `p` | Allocated GPU workers | Distributed speedup and GPU-time efficiency |
| `K` | Spark partitions containing documents | Task granularity affects dispatch overhead and ready-request supply. |
| `B = batching.chunk_width` | Maximum independent chunk requests in one tensor `generate()` | Padding and EOS reduce useful work. Memory limits the feasible width. |
| `S = chunking.max_source_tokens` | Source tokens per chunk request | Longer inputs change call counts and can change summary quality. |
| Weight format | FP16 reference or optional NF4 | Lower weight memory may allow larger batches, with added inference overhead. |

Batch width is batch size. The number of physical batches is an observed count;
it usually falls when more requests fit in each batch. It is not another control
that can be raised independently while keeping the same work. Merges remain
width one in these comparisons.

## Main comparisons, in interpretation order

| Stage | Comparison and controls | Expected mechanism and limits |
|---|---|---|
| Length variability and strong scaling | A equal-count versus B token-balanced placement on each matched workload. Vary `p` from 1 to 3. Use FP16 with `S=2048` at chunk width one. `K_main` stays fixed. | More variable document demand may create larger tails. Token balancing may reduce them, though native Spark dispatch may already handle them well. More GPUs may expose preparation or merge costs. |
| Partition-count control | A/B on the high-variability workload at `p=3`. Compare `K=p` with `K_main` at chunk width one. | Smaller partitions may remove much of the imbalance at the cost of extra dispatch work. This checks whether the placement baseline was competitive. |
| FP16 batching interaction | A/B on the low/high manifests at `p=3`. Hold `K_main` and `S=2048` fixed; compare width one with a validated higher width. | Tensor batches may improve local throughput. Padding and inactive EOS slots reduce useful work within a batch. Underfilled batches can limit the gain, while scalar merges and worker tails affect the complete job. |
| Natural-workload check | Repeat selected policy/batching comparisons on one unchanged, uniformly sampled manifest. | Check whether the conclusion also appears outside length-targeted workloads. The sample can overlap the length strata and is not independent evidence for all of them. |

The first stage varies **length variability** while matching workload size and
source composition. It does not simply compare more total text with less text.
Different reports can still generate different work. Interpret runtime alongside
chunk/merge counts and generated-token totals, with a separate quality assessment.
Keep each policy's own one-GPU baseline and the same partition membership across
its strong-scaling series.

Prepare and inspect studies in this order. Within measured studies, use seeded
randomized condition order and paired repetitions rather than running every
baseline first and every treatment later. Shared conditions can appear in several
comparison groups in one campaign without being submitted twice. The runner does
not import baseline attempts automatically from a different campaign. If studies
are launched as separate campaigns, explicitly budget any repeated controls;
do not silently claim the proposal's baseline-reuse counts still apply.
The [principal campaign guide](guides/principal-campaign.md) supplies a staged
24-condition/72-run specification with shared controls and a separate
four-condition/12-run natural check. Freeze the calibrated settings before
starting a measured campaign.

## Memory limits

The goal is the best validated **completed-document throughput**, with quality
and allocated GPU time visible. It is not to make the device report exactly
8 GiB used. Explore the feasible batch limit with memory headroom for full output
lengths and the longest scalar merge. A high memory reading alone does not show
that inference or the full job is running efficiently. Use the
[capacity checks and complete-job pilots](guides/calibration.md) on every required
GPU. The capacity diagnostic tests widths 1/2, then optionally 4. Larger widths
need their own capacity evidence.

**Optional chunk-size study:** compare 2,048, 4,096, 8,192, 12,288 and 16,384 source
tokens at fixed batch width, then compare widths at each retained size. Admit
each size only after checking memory and quality. Larger chunks may reduce call
and merge overhead, while longer inputs may cost more per call. The resulting
pipeline can have different generated work and summaries. See
[chunk size and batching](guides/chunk-size-batching.md).

For example, `(B=2, S=2048)` and `(B=1, S=4096)` each contain nominally 4,096 source
tokens in a full batch. They do not perform equivalent inference: the first has
two requests and two output allowances, while chunk boundaries and merging also
change across the full job. Equal `B*S` is an explanatory comparison, not proof
of equal computation or memory. The backend's cache grows with sequence length;
attention and other work also matter. See the pinned
[cache](https://huggingface.co/docs/transformers/v4.51.3/kv_cache) and
[inference](https://huggingface.co/docs/transformers/v4.51.3/llm_optims) documentation.

**Optional quantization study:** compare the [NF4 backend](guides/quantization.md)
with FP16 using the **same** documents and placement. Keep `S` and `B` fixed, along
with the GPU count. Validate capacity on real GPUs for every admitted setting.
Then compare
the best calibration-selected feasible batching setting for each format under
the same GPU memory capacity. The first contrast measures a format change; the
second asks whether memory savings enable a better operating point. Keep the
same output limit and coverage rules in both. Apply the same quality assessment.

Weight quantization can free memory without making individual calls faster;
quantization/dequantization can add latency. It also does not automatically
quantize the KV cache. Thus extra batch capacity and a net job-time gain must be
measured separately. Quantization may change quality and generation lengths.
The pinned [quantization guidance](https://huggingface.co/docs/transformers/v4.51.3/llm_optims#quantization)
and [bitsandbytes options](https://huggingface.co/docs/transformers/v4.51.3/quantization/bitsandbytes)
describe these mechanisms; they are not measurements of our implementation.
Run this extension after the primary study. Select the comparisons needed to
test the memory benefit without varying every control at once.

## How supporting experiments fit

| Experiment | Question it adds to the narrative | Required evidence or controls |
|---|---|---|
| [Estimated-compute placement](guides/compute-cost.md) | Is source-token volume missing predictable chunk/merge demand? | Compatible disjoint calibration and a positive cost screen for the selected target. |
| [Independent chunks](guides/independent-chunks.md) | Would changing the distribution unit reduce document tails? | Preserve the merge graph. Include regrouping costs and barriers in job time. |
| [Workload-size sweep](guides/workload-sizes.md) | At which tested sizes do balancing savings exceed preparation and placement costs? | Comparable distributions, with overhead counted once. |
| [Reduced weak scaling](guides/workload-sizes.md) | Can more GPUs handle proportionally more work at similar completion time? | Preserve workload construction rules as work grows with GPU count. |
| Adaptive waiting, conditional | Could more requests become ready within the admission bound? | Evidence of underfilled batches that waiting could improve. |
| Worker-pull scheduling, conditional | Do substantial tails persist after tuning native Spark partitions? | Residual-tail evidence, with coordination cost included in job time. |

Further options in the proposal include continuous batching. Access to a fourth
GPU could support a heterogeneous-hardware comparison. CPU/GPU preparation
overlap is another optional system change. Each needs an observed bottleneck
that justifies the added scope.

Use [instrumentation](guides/instrumentation.md) throughout. Compare complete-job
time and documents per allocated GPU-hour with actual generated work. Batch
occupancy and memory measurements explain local inference limits. Task tails
and dependency delays explain gaps between workers. Complete ROUGE-L and the preselected manual review
before accepting a throughput/quality tradeoff. A negative result should identify
the measured limitation and can be a valid outcome.

The [operating sequence](guides/reproducing-experiments.md) covers execution
through local reproduction. [Table and figure exports](guides/result-exports.md)
feed the [report build](report/how-to.md).
