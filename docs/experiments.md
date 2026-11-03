# Experiments

The study measures how source-token balancing affects completed-document
throughput under native Spark scheduling. Worker traces show whether unequal
task demand leaves a final-worker tail. A separate batching comparison measures
local GPU inference and its effect on the placement-policy comparison, including
memory limits and merge dependencies.

The FP16 baseline is evaluated before extensions that address an observed limit.
The mechanisms described below are hypotheses. The
[proposal](proposal/proposal.md) defines the core study. The
[approach diagrams](diagrams.md) illustrate selected comparisons. Chunk-size and
quantization studies are optional.

The experiment runner and comparison modules share one pipeline. A campaign
specification selects treatments without copying the inference code. Frozen
campaigns retain exact inputs and source snapshots. Their plans fix the run order,
and every attempt keeps its evidence. See the
[operating sequence](guides/reproducing-experiments.md) for deployment and commands.
The [experiment plan](proposal/experiment-plan.md) defines the selected follow-up
on larger natural workloads, including exact workload seeds, the A/B-by-partition
matrix and the checks required before execution. The comparisons below describe
the original study and optional extensions; they are not an instruction to rerun
every completed campaign.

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

## Main comparisons

| Stage | Comparison and controls | Mechanism being tested and limits |
|---|---|---|
| Length variability and strong scaling | A equal-count versus B token-balanced placement on each matched workload. Vary `p` from 1 to 3. Use FP16 with `S=2048` at chunk width one. `K_main` stays fixed. | More variable document demand may create larger tails. Token balancing may reduce them, though native Spark dispatch may already handle them well. More GPUs may expose preparation or merge costs. |
| Partition-count control | A/B on the high-variability workload at `p=3`. Compare `K=p` with `K_main` at chunk width one. | Smaller partitions may remove much of the imbalance at the cost of extra dispatch work. This measures the effect of partition granularity on the placement comparison. |
| FP16 batching interaction | A/B on the low/high manifests at `p=3`. Hold `K_main` and `S=2048` fixed; compare width one with a validated higher width. | Tensor batches may improve local throughput. Padding and inactive EOS slots reduce useful work within a batch. Underfilled batches can limit the gain, while scalar merges and worker tails affect the complete job. |
| Natural-workload check | Repeat selected policy/batching comparisons on one unchanged, uniformly sampled manifest. | Check whether the conclusion also appears outside length-targeted workloads. The rule permits overlap, but the realized main manifests are source-disjoint. This is not independent replication of each profile. |

The first stage varies **length variability** while matching workload size and
source composition. It does not simply compare more total text with less text.
Different reports can still generate different work. Interpret runtime alongside
chunk/merge counts and generated-token totals, with a separate quality assessment.
Keep each policy's own one-GPU baseline and the same partition membership across
its strong-scaling series.

The studies are prepared in the order shown. Within each measured study, seeded
randomization determines condition order and pairs repetitions. Shared conditions
can appear in several comparison groups within one campaign and are submitted
once.

The runner does not import baseline attempts from other campaigns. Separate
campaigns therefore need a budget for repeated controls; the proposal's reuse
counts apply only when those controls are shared. The
[principal campaign guide](guides/principal-campaign.md) provides a staged
24-condition/72-run specification and a separate four-condition/12-run natural
check. Calibrated settings are frozen before measurements.

## Memory limits

The evaluation measures completed-document throughput together with quality and
allocated GPU time. Batch capacity checks leave memory headroom for full output
lengths and the longest scalar merge. Reaching 8 GiB of device use is not an
evaluation target: memory occupancy alone does not establish inference or job
performance. Use the
[capacity checks and complete-job pilots](guides/calibration.md) on every required
GPU. The capacity diagnostic uses an ordered width ladder through sixteen.
Each retained wider prefix needs its own padded capacity evidence.

**Optional chunk-size study:** compare 2,048, 4,096, 8,192, 12,288 and 16,384 source
tokens at fixed batch width, then compare widths at each retained size. Admit
each size only after checking memory and quality. Larger chunks may reduce call
and merge overhead, while longer inputs may cost more per call. The resulting
pipeline can have different generated work and summaries. See
[chunk size and batching](guides/chunk-size-batching.md).

The separate [input-volume comparison](guides/input-volume.md) contrasts those
scalar lengths with 2,048-token chunks at widths 1/2/4/6/8. Its nine unique
conditions share one baseline and keep the same FIFO admission window. It
reports actual batch filling and equal-token shape contrasts without requiring
the longer inputs to fit at width two.

The [completed three-shape benchmark](../evidence/input-shape-benchmark/README.md)
uses 2,000-token chunks at widths one and sixteen and 32,000-token chunks at
width one, with three repetitions per condition. All nine runs are retained.
All nine output comparisons pass structural checks, but changed summaries leave
preservation inconclusive. Its [findings](findings.md#sixteen-short-requests-versus-one-long-request)
report paired times with actual batch filling and generated work; the separate
thirteen calibration timings remain outside the benchmark count.

For example, `(B=2, S=2048)` and `(B=1, S=4096)` each contain nominally 4,096 source
tokens in a full batch. They do not perform equivalent inference: the first has
two requests and two output allowances, while chunk boundaries and merging also
change across the full job. Equal `B*S` is an explanatory comparison, not proof
of equal computation or memory. The backend's cache grows with sequence length;
attention and other work also matter. See the pinned
[cache](https://huggingface.co/docs/transformers/v4.51.3/kv_cache) and
[inference](https://huggingface.co/docs/transformers/v4.51.3/llm_optims) documentation.

**Optional NF4 study:** compare FP16 and NF4 on the same complete-document
workload after the principal study. Keep source chunk size, GPU count and
placement fixed. Compare common batch widths first, using matched FP16 controls.
Use separate calibration to select any higher width, with capacity checks on
every admitted GPU. A comparison using different widths changes both weight
format and batching and must be described as a joint treatment. Preserve the
same source coverage and output allowance, and assess summary quality. See the
[quantization guide](guides/quantization.md).

Weight quantization can free memory without making individual calls faster;
quantization/dequantization can add latency. It also does not automatically
quantize the KV cache. Thus extra batch capacity and a net job-time gain must be
measured separately. Quantization may change quality and generation lengths.
The pinned [quantization guidance](https://huggingface.co/docs/transformers/v4.51.3/llm_optims#quantization)
and [bitsandbytes options](https://huggingface.co/docs/transformers/v4.51.3/quantization/bitsandbytes)
describe these mechanisms; they are not measurements of our implementation.
Run this extension after the primary study. Select the comparisons needed to
test the memory benefit without varying every control at once.

## Supporting experiments

| Experiment | Research question | Required evidence or controls |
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
and dependency delays explain gaps between workers. Use ROUGE-1/2/L and automatic
completeness checks when assessing a throughput/quality tradeoff; neither
establishes factual accuracy. Where a treatment does not improve
performance, report the measured conditions and limitations.

The [operating sequence](guides/reproducing-experiments.md) covers execution
through local reproduction. [Table and figure exports](guides/result-exports.md)
feed the [report build](report/how-to.md).
