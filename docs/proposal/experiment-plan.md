# Experiment configuration plan

Use the nine study groups in [the experiment list](../experiments.md).
Use FP16 and three timing repetitions per condition. A means equal count,
B means source-token balancing, and C means estimated-compute balancing.
Prepare `large-shared` for the remaining measurements. Its
[run programme](../../configs/experiments/large/run-programme.toml) references the
experiment definitions and schedules each exact configuration/manifest once per
repetition. Continue the existing `af` campaign separately.
Study names identify the configurations below; the proposal retains its original
numbering. Proposal items 1–3 correspond to Studies 1–3, and proposal items 4–7
to Studies 5–8. Natural-workload checks and input-shape sensitivity were
unnumbered in the proposal. Its conditional items 8–9, batch waiting and
worker-pull, are outside this run matrix.

## Workloads

| Input | Documents per run | Manifest |
|---|---:|---|
| Low variability | 500 | [Low](../../configs/workloads/reduced-500/low-500.json) |
| Moderate variability | 500 | [Moderate](../../configs/workloads/reduced-500/moderate-500.json) |
| High variability | 500 | [High](../../configs/workloads/reduced-500/high-500.json) |
| AF placement selections | 1,000 each | [AF01](../../configs/workloads/af/af01.json), [AF02](../../configs/workloads/af/af02.json), [AF03](../../configs/workloads/af/af03.json) |
| New natural batching and input shapes | 500 | [Uniform AF01 subset](../../configs/workloads/reduced-500/natural-500.json) |
| Workload-size and weak-scaling family | 500 / 1,000 / 1,500 | [Matched family](../../configs/workloads/reduced-500/README.md#workload-size-and-weak-scaling) |

The low/moderate/high selections have identical GAO/CRS counts (314/186) and
distinct source content across profiles. Their source-token totals are
5,081,904 / 5,079,429 / 5,085,650 respectively.
Their CV targets are 0.10/0.50/1.00, with absolute tolerance 0.05 and source-token
matching within 2%. Keep their exact ordered IDs and hashes. The
[reduction record](../../configs/workloads/reduced-500/selection.json) binds the
parents, sampling seeds and achieved checks. The new natural input is a uniform
500-report subset of AF01, shared by the batching and input-shape comparisons.
It is not an independent AF workload draw. The frozen AF inputs stay unchanged.
These profiles contain different content and inference graphs. They are one
constructed profile family, so comparisons do not isolate CV and selector seeds
do not establish independent profile-family replications.

All inputs exclude the 24 calibration and 285 earlier benchmark sources from
the pinned index. The fresh pool contains 17,195 sources. AF selections retain
2,808 distinct sources in total, with pairwise overlaps 64/68/62. The
[reduction procedure](../../configs/workloads/reduced-500/README.md#reproduce-the-selection)
replays the new inputs from their parents. AF retains its
[source replay](../guides/data-preparation.md#fresh-natural-workloads) and
[source-pool records](../../evidence/workload-design/README.md).

For weak scaling, preserve equal document demand and K per GPU. Use nested
blocks with source-token totals within 1% of their block mean, chunk counts
within 2%, merge counts within 1%, and maximum pairwise length-CDF distance
0.05. The [reduction record](../../configs/workloads/reduced-500/selection.json)
validates these bounds for the 500-report blocks, with a maximum CDF distance 0.024.

## Experiment configurations

`p` is GPU count, `K` is partition count, `S` is source tokens per chunk and
`W` is chunk batch width. Ordered merge width stays one.

| No. | Input | Changed settings | Other settings | Run plan | Source definition |
|---:|---|---|---|---|---|
| 1 | Low/moderate/high, 500 each | A/B; p=1/2/3 | K=12, S=2048, W=1 | `large-shared` | [Principal](../../configs/experiments/large/principal.toml) |
| 2 | Low/high, 500 each | A/B; W=1/4 | p=3, K=12, S=2048 | `large-shared` | Principal |
| 3 | High, 500 | A/B; K=3/12 | p=3, S=2048, W=1 | `large-shared` | Principal |
| 4, natural placement | AF01–AF03, 1,000 each | A/B; K=3/12/48 | p=3, S=2048, W=4 | `af` | [AF specification](../../configs/experiments/large/natural-partition.toml) |
| 4, batching check | Natural subset, 500 | A/B; W=1/4 | p=3, K=12, S=2048 | `large-shared` | Principal |
| 5 | High, 500 | Document-owned / independent chunks | B, p=3, K=12, S=2048, W=1 | `large-shared` | [Execution policy](../../configs/experiments/large/execution-policy.toml) |
| 6 | Matched family, 500/1,000/1,500 | N; A/B | p=3, K=12, S=2048, W=1 | `large-shared` | [Combined workload scaling](../../configs/experiments/large/workload-scaling.toml) |
| 7 | Same matched family | (N,p,K)=(500,1,4)/(1000,2,8)/(1500,3,12); A/B | S=2048, W=1 | `large-shared` | Combined workload scaling |
| 8 | High, 500 | A/B/C | p=3, K=12, S=2048, W=1 | `large-shared` | [Estimated compute](../../configs/experiments/large/estimated-compute.toml) |
| 9 | Natural subset, 500 | Matched input-shape ladder below | B, p=1, K=12 | `nebula-input-shape` | [Input shapes](../../configs/experiments/nebula/input-shape.toml) |

The principal specification covers Studies 1–3 and Study 4's 500-report natural
batching check. It includes contemporary width-one/four controls for that subset
rather than importing timings from the separate AF campaign.
The shared programme uses the high-profile A/B controls for estimated-compute
placement, and its B control for the document-owned comparison. Study 9 uses its own one-GPU Nebula controls.

Preparing `af` freezes this natural-placement design as a separate instance from
tracked inputs. It does not replace or restart the existing frozen AF campaign.

Studies 6–7 share their 1,500-report, three-GPU A/B conditions within one combined
specification: ten unique conditions, thirty runs and fifteen output pairs.
Those pairs compare A/B on the same manifest; comparisons across workload sizes
concern timing rather than per-document text equality. Other cross-study reuse
requires the same frozen controls, manifests and declared comparison design;
matching document count alone is insufficient.

Policy C requires a compatible positive screen for the actual target manifest
and K. The [new high-500 screen](../../evidence/workload-design/compute-cost-high-500/README.md)
uses the unchanged calibrated model without evaluation timings or refitting.
The [configuration inventory](../../configs/README.md) distinguishes these presets
from historical recipes and personal development configurations.

## Campaign counts

A condition fixes a workload and its scientific controls. A timing repetition
measures that condition again on the same documents. Each condition/repetition
combination is one planned run. An attempt is one execution of that run, so a
failed attempt followed by a retry adds an attempt, not another planned
repetition. A run contributes an accepted timing only after its saved execution
evidence passes validation.

Required output pairs identify two planned runs whose summaries must be checked.
Their count is separate from runs and attempts. Missing partners remain required;
changed text stays inconclusive under the declared preservation rule.

| Execution cohort | Unique conditions | Timing repetitions | Planned runs | Required output pairs |
|---|---:|---:|---:|---:|
| `large-shared`, Studies 1–8 | 40 | 3 | 120 | 126 |
| Existing `af`, natural placement | 18 | 3 | 54 | 63 |
| `nebula-input-shape`, Study 9 | 11 | 3 | 33 | 45 |
| **Total across all cohorts** | **69** | **3** | **207** | **234** |

For AF, **54 = 3 workloads × 3 partition counts × 2 policies × 3 repetitions**.
Its 27 same-K A/B output pairs and 36 same-policy partition-count pairs give 63.
The [AF matrix](#primary-configuration-matrix) shows the individual cells.

The four Ecetesla source definitions contain 43 condition slots. Exact configuration
and manifest matches reduce these to **40 conditions**, saving **nine runs** at three
repetitions. Every source condition and numbered experiment maps to its actual
run IDs in the frozen programme. Shared observations do not add repetitions or
independent workload samples. The exported `experiment-runs.csv` supplies those
references; measured values remain in `runs.csv`.

The high-profile and weak-family 500-report manifests have identical ordered
documents but different manifest metadata. They remain separate measured inputs.
AF's frozen cohort also retains its own controls. Sharing requires exact inputs
within the new common source/runtime snapshot.

Use run-order seed **845110** for the shared programme. Randomize matched policy
blocks within each repetition and randomize policy order inside each block.
Every unique condition occurs once in each of the three repetitions. Comparisons
across blocks match repetitions and report their start-time gaps. Original
component seeds describe standalone campaigns and do not control this schedule.
Individual `large-*` presets remain available for separately selected fresh
studies; their jobs are not additional submissions in the shared programme.

## Primary configuration matrix

Study 4's AF arm keeps its existing run-order seed **852401**, placement seed 42,
three GPUs, S=2048 and W=4. Randomize A/B order inside each adjacent workload/K
block and randomize the nine blocks within each repetition.

| Workload | Spark partitions K | Placement | Distinct conditions | Paired timing blocks | Planned runs |
|---|---:|---|---:|---:|---:|
| AF01 | 3 | A / B | 2 | 3 | 6 |
| AF01 | 12 | A / B | 2 | 3 | 6 |
| AF01 | 48 | A / B | 2 | 3 | 6 |
| AF02 | 3 | A / B | 2 | 3 | 6 |
| AF02 | 12 | A / B | 2 | 3 | 6 |
| AF02 | 48 | A / B | 2 | 3 | 6 |
| AF03 | 3 | A / B | 2 | 3 | 6 |
| AF03 | 12 | A / B | 2 | 3 | 6 |
| AF03 | 48 | A / B | 2 | 3 | 6 |
| **Total** | | | **18** | **27 A/B pairs** | **54** |

Declare **63 required output pairs**: 27 same-K A/B pairs and 36 same-policy
K=3 versus K=12/48 pairs. Apply its exact
[frozen analysis protocol](../../configs/experiments/natural-partition-analysis.json).
Do not restart accepted, conforming AF runs to implement the other studies.

## Input-shape configuration matrix

| Nominal source tokens per full call | 2,048-token chunk width | Scalar chunk limit at width one |
|---:|---:|---:|
| 2,048 | 1 | 2,048 |
| 4,096 | 2 | 4,096 |
| 8,192 | 4 | 8,192 |
| 16,384 | 8 | 16,384 |
| 24,576 | 12 | 24,576 |
| 30,720 | 15 | 30,720 |

Study 9 has eleven unique conditions, sharing the 2,048-token width-one baseline:
**33 runs** and **45 required output comparisons** at three timings. The endpoint
is the last row of the same study, on the same 500-report natural subset. Use
Nebula's own frozen order with seed 845107. Its baseline and comparisons are
separate from the Ecetesla and AF campaigns.

The common two-model Nebula operating point uses a 1,024-token output cap for
both chunk and merge calls, with a 31,687-token merge-source ceiling and the
same 32,768-token context. The completed 256-token cohort remains separate.
The [budget comparison](../findings.md#output-budget-calibration-on-24-reports)
records the selection and its quality limits.

Wider short-input batches and a long-chunk width-one/two grid are conditional
subcomparisons, not additional scheduled campaigns. A wider batch need not have
a scalar partner: context limits apply to each sequence, while GPU memory must
accommodate the complete batch. Any selected extension needs its exact capacity,
comparison and analysis declarations before freezing.

## Optional width-four versus width-eight pilot

If selected, include this pilot in the common execution step before freezing a
new placement cohort. Its analysis belongs in
[#75](https://github.com/waterlooECE/SPARK-LLM/issues/75). The question is whether
width eight gives a useful reduction in complete-job time compared with width
four under both A and B. Width four remains a valid comparison point; this pilot
does not assume that it is optimal or that width eight will be faster.

- Use the same ordered 500-report high-variability manifest in all four
  conditions: A/B at W=4/8. Keep p=3, K=12 and S=2048, with the shared model,
  generation and two-report FIFO controls. Ordered merges stay at width one.
- Before timing, declare the minimum useful gain and the decision rule. Verify
  exact padded capacity and actual-input preparation for the selected runtime
  on every participating GPU, following the [capacity procedure](../guides/calibration.md).
- Freeze three randomized matched blocks, each containing all four conditions:
  **12 pilot jobs**. Declare the six within-policy W=4 versus W=8 output pairs.
  Retain all attempts and use the shared timing and output-preservation rules.
- Report T4/T8 for each policy and repetition, alongside complete-job times and
  observed variation. Use actual batch widths, padding, generated work and peak
  memory to interpret the result, following the
  [measurement reference](../reference/measurements.md).

Use the result to decide whether a width-eight extension is worth including in
a fresh design. Keep the declared width-one/four comparisons and use the same
widths under both policies. A high-profile pilot alone does not establish the
preferred width for the low or natural profiles, or for Nebula Study 9.

These optional jobs are outside the scheduled matrix and its run counts. Keep
pilot evidence separate from the main comparisons. Any extension needs updated
specifications, output pairs and run mapping before freezing; do not add it to an
existing frozen plan or replace accepted controls. AF retains its original
1,000-report, width-four campaign and order.

## Shared controls and execution requirements

Unless a matrix changes them, use these fixed controls:

| Control | Setting |
|---|---|
| Dataset | GovReport `plain_text`, training revision `32feeaede49fed993aef070bc4da09263fd0429a` |
| Model and tokenizer | Qwen2.5-1.5B-Instruct, revision `989aa7980e4cf806f80c7fef2b1adb7bc71aa306`; FP16, SDPA |
| GPU execution | Ecetesla uses RTX 3070 workers; Study 9 uses one RTX PRO 6000 Blackwell worker on Nebula. One task slot and one persistent replica per GPU within each application |
| Document execution | Document-owned; source chunks and ordered merges stay in the document's partition task |
| Batch formation | Left padding, FIFO, at most two admitted reports, zero intentional wait; maximum width from the experiment matrix |
| Generation | Fixed prompts/template and greedy natural EOS. Frozen Ecetesla and completed Nebula cohorts use 256 generated tokens per request. The new common two-model Nebula operating point uses 1,024 |
| Merging | Width one and fixed source-derived recursion. Frozen 256-token cohorts use fan-in 124 and a 32,000-token payload limit; the new Nebula cohorts use fan-in 30 and 31,687 tokens |
| Cache and startup | Pinned local assets, fresh model initialization per application with one declared scalar warmup; no completed-summary reuse |
| CPU and runtime | One task core and one PyTorch thread per replica; pinned versions from the selected platform configuration |
| Timing | Configuration/raw preparation through written accepted summaries and trace checks; shutdown and offline scoring follow |

The [pinned model card](https://huggingface.co/Qwen/Qwen2.5-1.5B-Instruct/blob/989aa7980e4cf806f80c7fef2b1adb7bc71aa306/README.md)
specifies 32,768 context tokens. With the saved 50-token chunk wrapper and
256-token output allowance, the source-only arithmetic limit is 32,462 tokens.
Use **30,720** for the largest exact 2,048-token-multiple comparison. A separate
capacity-only check may test **32,462**; do not substitute it into a matched row.
Actual GPU memory capacity still requires measurement.

Require successful exact-shape padded capacity and actual-manifest preparation
checks before execution. Check width fifteen at exactly 2,048 source tokens,
the selected scalar lengths and longest merges on each GPU. Earlier proofs at
2,000 or 24,000 tokens do not establish capacity for the new exact shapes.
Freezing and installing inputs do not perform these checks. See
[capacity checks](../guides/calibration.md).

Freeze each new cohort's manifests, assignments, seeded order and output pairs.
Use the [larger-workload analysis protocol](../../configs/experiments/large/analysis.json)
for the new specifications. Retain every accepted timing, failed attempt,
exclusion reason and output. Changed summary text remains inconclusive under
the declared preservation rule. Generation counts, actual widths and padding
accompany complete-job throughput.

Follow [experiment preparation](../guides/prepare-experiment.md) to use a preset
or prepare a separate design, then [run and monitor](../guides/run-experiments.md).
Measurements and interpretation belong in [findings](../findings.md) and the
[evidence records](../../evidence/README.md).
