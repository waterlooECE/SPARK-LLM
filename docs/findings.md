# Study findings

The complete FP16 study contains **84 accepted runs**, with three repetitions of
28 conditions. The principal campaign contributes 72 runs; the separate natural
sample contributes 12. Every run processes 48 unchanged reports. The
[evidence index](../evidence/README.md) describes the retained raw archives and
reproduction commands. A separate six-run execution-policy comparison and
30-run workload-size/weak-scaling study bring the retained set to 120 accepted
runs in distinct cohorts. [Per-run diagnostics](../evidence/full-study/runs.csv) and
the [main-study ranked review](../evidence/full-study/rerun-review.csv) retain
the original 84-run diagnostics. The [combined review](../evidence/all-study-review/README.md)
covers all 120 accepted runs and 40 conditions.

## Placement depends on task granularity

The scalar length-scaling result is unchanged: at K=12, high variability and
three GPUs, B saves a median 8.3% complete-job time, ranging from 7.8% to 11.4%.
Individual three-GPU speedups range from 2.42 to 2.86 relative to each policy's
one-GPU baseline in the same repetition. The
[scalar checkpoint](../evidence/length-scaling/analysis.json) retains the other
worker counts and workload profiles.

The completed partition control changes how broadly that result applies.
Equal count at K=3 takes a median 392.8 s, close to token balancing at K=12
(392.7 s). At K=3, B saves -4.71%, -3.06% and +0.38% in the three repetitions.
Increasing K therefore does not improve both policies on this workload. The
K=12 advantage does not establish a benefit over every competitive native Spark
setting. The K=3 and K=12 measurements were taken in separate stages.

## Batching and the natural workload

Width four reduces complete-job time in every matched comparison, with speedups
from **1.43 to 1.71**. These are observed timing gains; output preservation under
batching remains inconclusive. Merges stay scalar, and every required call is
present. Generated-token totals change slightly across treatments, so these
measurements are not a claim of identical inference work.

The table gives same-repetition B savings: `100 * (A - B) / A`. Positive values
favor token balancing. All rows use three GPUs and K=12.

| Workload | Chunk width | R1 saving (%) | R2 saving (%) | R3 saving (%) |
|---|---:|---:|---:|---:|
| Low | 1 | +0.80 | -0.58 | -1.46 |
| Low | 4 | +1.80 | -0.84 | +3.56 |
| High | 1 | +11.38 | +7.80 | +8.29 |
| High | 4 | -1.18 | +8.78 | +2.48 |
| Natural | 1 | +10.38 | +11.41 | -5.50 |
| Natural | 4 | +15.71 | +8.55 | +4.27 |

The absolute A/B saving in seconds on the high workload is smaller under batching
in every repetition; the width-four contrast changes sign. The natural sample favors B at width four in all three
repetitions, while its scalar contrast changes sign. Its batching interaction
also changes sign. These results support studying the mechanisms together;
they do not support multiplying separate speedups or assuming a uniform policy
benefit.

Mean physical chunk width ranges from 3.32 to 3.64 when four is requested.
Padding consumes about 6.2% to 8.8% of padded input slots; inactive EOS positions
consume about 15.1% to 18.2% of generated slots. Merges account for roughly
26% to 30% of summed generation work under batching. The largest sampled
width-four device-memory peak is 4.34 GiB, below 8 GiB. These observations do not
establish the capacity or benefit of a larger width.

## Quality and correctness

All **102 required comparisons pass structural validation**. Of these,
**75 preserve identical text** and **27 are inconclusive** under the declared
output-preservation rule. The inconclusive cases involve batching. A/B at
width four changes five summaries on each matched workload and three on the
natural sample. Scalar A/B and partition-count controls preserve text.

The table shows width four minus width one. The same changes recur in all three
repetitions. Values are document-macro F1 differences, not percentages.

| Workload | Policy | Changed summaries | ROUGE-1 change | ROUGE-2 change | ROUGE-L change |
|---|---|---:|---:|---:|---:|
| Low | A | 18/48 | -0.00408 | +0.00076 | -0.00054 |
| Low | B | 19/48 | -0.00488 | -0.00125 | -0.00222 |
| High | A | 17/48 | +0.00223 | -0.00064 | -0.00116 |
| High | B | 18/48 | +0.00149 | -0.00034 | -0.00024 |
| Natural | A | 15/48 | -0.00107 | +0.00250 | +0.00089 |
| Natural | B | 16/48 | -0.00005 | +0.00306 | +0.00247 |

Every condition produces identical text across its own three repetitions.
The 4,032 document executions contain 254 unique source/reference/summary triples.
Repetitions are not independent quality samples. ROUGE differences are mixed;
no quality margin was declared for changed text. The results do not establish
quality equivalence or factual accuracy. Extra timing repetitions cannot resolve
that evaluation gap. The cause of the text differences is not established here.

## Combined review and rerun decision

All **120 accepted runs pass structural checks**, with no failed or retried
Spark tasks or GPU sampler errors within those accepted runs. The raw archives
retain 121 attempts: 120 accepted measurements and the quota-interrupted first
attempt for `r003-n16-a-p1-b1`. Its explicit retry succeeded and is already
included. No accepted run is excluded and **no mandatory rerun is identified**.
The [combined decision](../evidence/all-study-review/rerun-decision.json)
therefore records no new GPU batch.

The table ranks the largest observed ranges across all 40 conditions, extending
the earlier main-study list with the workload-size results. Range is
`100 * (maximum - minimum) / median` within a condition. This is a retrospective
descriptive ranking. Three observations do not establish distributional skew,
statistical significance or contamination. The
[full CSV](../evidence/all-study-review/condition-review.csv) retains every
condition; [per-run records](../evidence/all-study-review/runs.csv) link timings
and native metrics to original archive members. All rows below use p=3 and K=12,
except `kp` (K=3). `bhigh` is width four.

| Condition | R1 time (s) | R2 time (s) | R3 time (s) | Relative range |
|---|---:|---:|---:|---:|
| `n32-a-p3-b1` | 291.19 | 336.27 | 286.61 | 17.05% |
| `n16-a-p3-b1` | 158.98 | 179.45 | 179.74 | 11.57% |
| `natural-a-p3-b1` | 504.40 | 504.15 | 449.72 | 10.85% |
| `high-a-p3-bhigh` | 260.11 | 287.92 | 267.07 | 10.42% |
| `natural-a-p3-bhigh` | 323.96 | 316.43 | 295.53 | 8.99% |
| `high-a-p3-b1` | 445.73 | 410.96 | 428.22 | 8.12% |
| `high-b-p3-kp` | 417.89 | 398.78 | 391.30 | 6.67% |
| `moderate-a-p3-b1` | 422.40 | 411.78 | 438.63 | 6.36% |
| `natural-b-p3-b1` | 452.05 | 446.65 | 474.47 | 6.15% |
| `n16-b-p3-b1` | 164.82 | 155.19 | 158.38 | 6.08% |

The 32-report A condition takes 336.27 s in repetition 2, versus 291.19 and
286.61 s. Its final-worker-only native tail is 83.02 s, versus 23.85 and
19.17 s. Time outside execution changes by only 1.24 s across those runs.
The 16-report A condition takes 158.98, 179.45 and 179.74 s, with tails of
3.10, 37.19 and 38.25 s. Its time outside execution stays within 0.17 s.
Generated-token counts and final text repeat within each condition. These
co-occurring observations describe the variation without isolating a causal
contribution from the tail.

The high-profile width-four A run takes 287.92 s in repetition 2 versus
260.11 and 267.07 s. Its summed generation time is lower than in the other two
runs, while two workers finish about 55 s before the last worker. The faster
natural scalar A run in repetition 3 also has more even worker completion.
Native task-to-host assignments differ across repetitions. These are retained
observed scheduling outcomes, not established contamination.

Across all 120 accepted runs, time outside execution ranges from 36.23 to
39.20 s and assignment remains below 1.57 ms. The relative overhead share grows
as execution shortens. Driver phases are disjoint; accumulated generation work
and native tail intervals must not be added to wall time. Independent chunk
and merge tails keep their separate stage boundaries and are not physical
GPU-idle measurements.

The principal shared controls precede later treatments, leaving time confounding.
Saved probes cover 53 scalar runs and three transitions; later main-study checks
discarded their responses. The execution-policy campaign retains six pre-run
checks and the size campaign retains 31, including the interrupted attempt.
None continuously monitors unrelated host activity. That limitation does not
establish a reason to exclude an observation.

Any optional confirmation should retain the originals and use a fresh randomized
matched block. Replacing only slow A measurements would bias the comparison.
Across the campaigns, all 120 declared output comparisons pass structural
validation; 93 preserve identical text and 27 remain inconclusive. Every
condition repeats its own text across timings. More timing repetitions cannot
establish semantic noninferiority for changed summaries.

## Implementation implications

No inference or scheduling correction is supported by these results. Competitive
native partition settings should remain in any follow-up. The measured batch
occupancy and scalar merge share describe the tested request supply. They do
not measure a faster alternative admission rule. Reaching 8 GiB is not a performance objective, and the
FP16 results do not establish a quantization benefit.

The development controller now retains timestamped pre-run pool checks tied to
each new run. Offline diagnostics join the existing validated exports with
quality decisions and worker evidence. Report tables use the same checked values.
These changes were tested locally; the original run source and frozen plans
remain unchanged. The quality gap for changed summaries should be addressed
before making a stronger quality-preserving speedup claim.

## Document-owned versus independent chunks

The separate [execution-policy checkpoint](../evidence/execution-policy/) contains
six accepted runs on the same 48-report high-variability workload. It fixes
three GPUs, K=12, scalar FP16 inference and token-balanced merge placement.
The source-chunk layout is round-robin in the independent path. All three
required output-preservation comparisons pass. Every run processes 262 chunk
calls and 45 merge calls, with identical final summaries across the two modes.

| Repetition | Document-owned (s) | Independent chunks (s) | Saved (s) | Saved (%) |
|---|---:|---:|---:|---:|
| 1 | 387.04 | 386.83 | +0.21 | +0.05 |
| 2 | 387.45 | 387.60 | -0.15 | -0.04 |
| 3 | 394.42 | 385.73 | +8.69 | +2.20 |

Positive saving favors independent chunks. The median paired saving is 0.05%.
Two pairs are nearly equal, while repetition 3 favors independent chunks.
Three repetitions do not establish a consistent speedup or statistical
significance. These fresh document-owned controls belong to this comparison;
the earlier principal measurements are retained separately.

The independent chunk stage spans 284.95 to 286.06 s and its merge stage spans
61.22 to 63.34 s. Chunk-task maximum-to-median duration ratios are 1.087 to
1.102. Final-worker-only task intervals are 3.35 to 6.96 s during chunks and
0.11 to 2.34 s during merges. The document-owned combined-task intervals are
9.67 to 12.26 s. These stages contain different work, and the intervals cannot
be added or treated as physical GPU idle time.

The chunk-to-merge gap is 0.488 to 0.493 s, including collection and dispatch.
The regroup shuffle writes 351,864 bytes in each run. These counters do not
isolate transfer latency. Time outside the execution phase is 37.18 to 37.58 s.
Better chunk-stage balance therefore does not by itself show a complete-job
benefit. The global barrier and separate ordered merge stage also contribute
to the execution-policy result. This study does not isolate only placement,
and provides no batched or equal-count comparison.

All six pre-run pool checks are retained. No Spark task fails or retries, no GPU
sampler errors occur, and each allocated worker loads its model once. These
checks do not continuously monitor unrelated host activity. No failed run or
mandatory rerun is identified. The checkpoint preserves the raw campaign and
frozen analysis source needed to reproduce the exported comparisons.


## Workload size and reduced weak scaling

The separate [workload-size checkpoint](../evidence/workload-scaling/README.md)
contains all **30 accepted runs**, three repetitions of ten conditions. Its
16/32/48-report manifests share mean source length 10,172 tokens and source
composition 5:3 (GAO/CRS), with length CV 0.866–0.870. Content differs across
sizes and from the principal high profile. Each pair of family members shares
one report; these are not nested samples or independent replications of the
principal workload.

All **15 required output comparisons pass** with identical final text. Each
condition also preserves text across repetitions. All 864 document executions
complete their prescribed graph. The original quota-interrupted attempt and
its accepted explicit retry remain in the raw archive. There are no failed or
retried Spark tasks within the accepted runs. All 31 campaign-linked pre-run
checks are retained, including the interrupted attempt. They do not establish
continuous absence of unrelated activity.

At three GPUs and K=12, the complete-job time saved by token balancing is:

| Reports | R1 saving | R2 saving | R3 saving | Median paired seconds saved |
|---|---:|---:|---:|---:|
| 16 | -3.68% | +13.52% | +11.89% | +21.37 s |
| 32 | -1.10% | +12.15% | -2.10% | -3.21 s |
| 48 | +0.48% | +1.34% | +2.44% | +5.39 s |

There is no monotonic policy-benefit trend or universal break-even size. The
48-report benefit is smaller than in the principal high profile, whose reports
differ. All savings include preparation and assignment. Assignment takes less
than 0.86 ms; time outside execution is 36.59–38.26 s across the campaign.
At fixed three GPUs, its share falls from 20.4–23.6% for 16 reports to 9.1–9.4%
for 48 reports. This common overhead is charged to both policies and must not
be subtracted again from net savings.

Reduced weak scaling uses 16 reports and **162,752 source tokens per GPU**, with
K=4p. Time efficiency is `T(16,1)/T(16p,p)` within policy and repetition. At two
GPUs, median efficiency is 96.8% for A and 98.0% for B. At three, it is 95.8%
and 98.3%, with all three-GPU ratios ranging from **95.6% to 98.5%**. Runtime
therefore grows modestly as source volume increases proportionally over one
to three GPUs. This is descriptive evidence for this family. Generated tokens
per GPU differ by +0.40% at two GPUs and -0.45% at three, while content and
merge demand also differ. No larger-cluster or statistical-equivalence claim
follows.

The [full variation review](../evidence/workload-scaling/rerun-review.csv)
retains all conditions. The largest relative range is 17.1% for 32-report A at
p=3: 291.19, 336.27 and 286.61 s. The second repetition has an 83.02 s
final-worker-only tail, versus 23.85 and 19.17 s. These native completion
intervals describe the variation without establishing contamination. The
[decision record](../evidence/workload-scaling/rerun-decision.json) excludes no
accepted observation and identifies no mandatory rerun. The successful one-GPU
A retry occurs after the quota pause, leaving additional timing separation
within repetition three.

The selected [report](report/report.tex) and
[presentation](presentation/presentation.pptx)
include these results with their separate cohort and timing limits. The
[shared figure data](report/data/workload_scaling_data.json)
links the new panels to full-precision paired records and original run IDs.
