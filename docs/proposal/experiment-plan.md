# Experiment configuration plan

Use the nine study groups in [the experiment list](../experiments.md).
Use FP16 and three timing repetitions per condition. A means equal count,
B means source-token balancing, and C means estimated-compute balancing.
Study names identify the configurations below; the proposal retains its original
numbering. Proposal items 1–3 correspond to Studies 1–3, and proposal items 4–7
to Studies 5–8. Natural-workload checks and input-shape sensitivity were
unnumbered in the proposal. Its conditional items 8–9, batch waiting and
worker-pull, are outside this run matrix.

## Workloads

| Input | Documents per run | Manifest |
|---|---:|---|
| Low variability | 1,000 | [Low](../../configs/workloads/large/low-1000.json) |
| Moderate variability | 1,000 | [Moderate](../../configs/workloads/large/moderate-1000.json) |
| High variability | 1,000 | [High](../../configs/workloads/large/high-1000.json) |
| Natural selections | 1,000 each | [AF01](../../configs/workloads/af/af01.json), [AF02](../../configs/workloads/af/af02.json), [AF03](../../configs/workloads/af/af03.json) |
| Workload-size and weak-scaling family | 1,000 / 2,000 / 3,000 | [Matched family](../../configs/workloads/large/README.md#weak-scaling-family) |

The low/moderate/high selections have identical GAO/CRS counts (628/372),
10,163,860 source tokens each and distinct source content across profiles.
Their CV targets are 0.10/0.50/1.00, with absolute tolerance 0.05 and source-token
matching within 2%. Keep their exact ordered IDs and hashes. The
[selection record](../../configs/workloads/large/selection.json) binds the inputs.
These profiles contain different content and inference graphs. They are one
constructed profile family, so comparisons do not isolate CV and selector seeds
do not establish independent profile-family replications.

All inputs exclude the 24 calibration and 285 earlier benchmark sources from
the pinned index. The fresh pool contains 17,195 sources. AF selections retain
2,808 distinct sources in total, with pairwise overlaps 64/68/62. Use the
[source replay](../guides/data-preparation.md#fresh-natural-workloads) and retained
[source-pool records](../../evidence/workload-design/README.md) for verification.

For weak scaling, preserve equal document demand and K per GPU. Use nested
blocks with source-token totals within 1% of their block mean, chunk counts
within 2%, merge counts within 1%, and maximum pairwise length-CDF distance
0.05. The [selection record](../../configs/workloads/large/weak-selection.json)
validates these bounds for the shared family, with a maximum CDF distance 0.025.

## Experiment configurations

`p` is GPU count, `K` is partition count, `S` is source tokens per chunk and
`W` is chunk batch width. Ordered merge width stays one.

| No. | Input | Changed settings | Other settings | Preset | Specification |
|---:|---|---|---|---|---|
| 1 | Low/moderate/high, 1,000 each | A/B; p=1/2/3 | K=12, S=2048, W=1 | `large-principal` | [Principal](../../configs/experiments/large/principal.toml) |
| 2 | Low/high, 1,000 each | A/B; W=1/4 | p=3, K=12, S=2048 | `large-principal` | Principal |
| 3 | High, 1,000 | A/B; K=3/12 | p=3, S=2048, W=1 | `large-principal` | Principal |
| 4, natural placement | AF01–AF03, 1,000 each | A/B; K=3/12/48 | p=3, S=2048, W=4 | `af` | [AF specification](../../configs/experiments/large/natural-partition.toml) |
| 4, batching check | AF01, 1,000 | A/B; W=1/4 | p=3, K=12, S=2048 | `large-principal` | Principal |
| 5 | High, 1,000 | Document-owned / independent chunks | B, p=3, K=12, S=2048, W=1 | `large-execution-policy` | [Execution policy](../../configs/experiments/large/execution-policy.toml) |
| 6 | Matched family, 1,000/2,000/3,000 | N; A/B | p=3, K=12, S=2048, W=1 | `large-workload-scaling` | [Combined workload scaling](../../configs/experiments/large/workload-scaling.toml) |
| 7 | Same matched family | (N,p,K)=(1000,1,4)/(2000,2,8)/(3000,3,12); A/B | S=2048, W=1 | `large-workload-scaling` | Combined workload scaling |
| 8 | High, 1,000 | A/B/C | p=3, K=12, S=2048, W=1 | `large-estimated-compute` | [Estimated compute](../../configs/experiments/large/estimated-compute.toml) |
| 9 | AF01, 1,000 | Matched input-shape ladder below | B, p=3, K=12 | `large-input-shape` | [Input shapes](../../configs/experiments/large/input-shape.toml) |

The principal specification covers Studies 1–3 and Study 4's AF01 batching check.
It includes contemporary width-one/four controls for AF01 rather than importing
timings from the separate AF campaign.

Preparing `af` freezes this natural-placement design as a separate instance from
tracked inputs. It does not replace or restart the existing frozen AF campaign.

Studies 6–7 share their 3,000-report, three-GPU A/B conditions within one combined
specification: ten unique conditions, thirty runs and fifteen output pairs.
Those pairs compare A/B on the same manifest; comparisons across workload sizes
concern timing rather than per-document text equality. Other cross-study reuse
requires the same frozen controls, manifests and declared comparison design;
matching document count alone is insufficient.

Policy C requires a compatible positive screen for the actual target manifest
and K. The [new high-1,000 screen](../../evidence/workload-design/compute-cost-high-1000/README.md)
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

| Preset / campaign scope | Conditions within campaign | Timing repetitions | Planned runs | Required output pairs |
|---|---:|---:|---:|---:|
| `large-principal`, Studies 1–3 and AF01 batching | 28 | 3 | 84 | 102 |
| Existing `af`, natural placement | 18 | 3 | 54 | 63 |
| `large-execution-policy` | 2 | 3 | 6 | 3 |
| `large-workload-scaling`, Studies 6–7 | 10 | 3 | 30 | 15 |
| `large-estimated-compute` | 3 | 3 | 9 | 9 |
| `large-input-shape` | 11 | 3 | 33 | 45 |

For AF, **54 = 3 workloads × 3 partition counts × 2 policies × 3 repetitions**.
Its 27 same-K A/B output pairs and 36 same-policy partition-count pairs give 63.
The [AF matrix](#primary-configuration-matrix) shows the individual cells.

Principal has 18 scalar scaling conditions, four additional width-four
conditions, two additional K=3 conditions and four AF01 batching conditions:
**18 + 4 + 2 + 4 = 28**. The width-one and K=12 controls already present in the
scaling group are counted once. Studies 6–7 have **6 + 6 − 2 = 10** conditions,
sharing the two 3,000-report, three-GPU A/B conditions. The input-shape arms have
**6 + 6 − 1 = 11**, sharing their 2,048-token width-one baseline.

The five `large-*` presets total 162 planned runs. Adding the existing AF plan
gives 216 campaign-scoped run slots and 237 required output pairs. This is not
the number of runs remaining, or a count of globally distinct settings. Controls
repeated in separate campaigns remain separate measurements unless the frozen
design explicitly declares reuse. Historical accepted-run totals in the
[evidence index](../../evidence/README.md) describe different cohorts and do not
add new runs to this plan.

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
is the last row of the same study, on the same AF01 reports. Randomize all eleven
conditions within each timing block and freeze the order.

Wider short-input batches and a long-chunk width-one/two grid are conditional
subcomparisons, not additional scheduled campaigns. A wider batch need not have
a scalar partner: context limits apply to each sequence, while GPU memory must
accommodate the complete batch. Any selected extension needs its exact capacity,
comparison and analysis declarations before freezing.

## Shared controls and execution requirements

Unless a matrix changes them, use these fixed controls:

| Control | Setting |
|---|---|
| Dataset | GovReport `plain_text`, training revision `32feeaede49fed993aef070bc4da09263fd0429a` |
| Model and tokenizer | Qwen2.5-1.5B-Instruct, revision `989aa7980e4cf806f80c7fef2b1adb7bc71aa306`; FP16, SDPA |
| GPU execution | Three RTX 3070 GPUs; one task slot and one persistent complete replica per GPU within each application |
| Document execution | Document-owned; source chunks and ordered merges stay in the document's partition task |
| Batch formation | Left padding, FIFO, at most two admitted reports, zero intentional wait; maximum width from the experiment matrix |
| Generation | Fixed prompts/template, greedy natural EOS, maximum 256 generated tokens per request |
| Merging | Width one, fixed source-derived recursion, fan-in 124, 32,000-token payload limit |
| Cache and startup | Pinned local assets, fresh model initialization per application with one declared scalar warmup; no completed-summary reuse |
| CPU and runtime | One task core and one PyTorch thread per replica; pinned versions and lockfile from the proposal |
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
