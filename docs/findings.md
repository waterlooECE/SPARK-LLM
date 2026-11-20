# Study findings

The complete FP16 study contains **84 accepted runs**, with three repetitions of
28 conditions. The principal campaign contributes 72 runs; the separate natural
sample contributes 12. Every run processes 48 unchanged reports. The
[evidence index](../evidence/README.md) describes the retained raw archives and
reproduction commands. A separate six-run execution-policy comparison and
30-run workload-size/weak-scaling study, followed by nine compute-placement
runs, bring the first five cohorts to 129 accepted runs. The separate chunk-size
and input-shape cohorts add 27 and nine accepted runs, respectively, for
**165 accepted benchmark runs across seven earlier cohorts**. The larger
natural-workload campaign adds 54 runs, for **219 accepted benchmark runs
across eight cohorts**. The separate single-GPU Nebula study adds 33 timings
on 500 reports, bringing that inventory to **252 accepted runs across nine cohorts**.
A separate 1,024-token Nebula cohort adds 33, for **285 accepted runs across ten cohorts**.
A completed 7B cohort adds another 33, for **318 accepted runs across eleven
cohorts**. All three Nebula cohorts reuse the same 500 source reports; the
matched 1,024-token model comparison controls their execution settings.
Earlier checkpoints retain their original scopes.

[Per-run diagnostics](../evidence/full-study/runs.csv) and the
[main-study ranked review](../evidence/full-study/rerun-review.csv) retain the
original 84-run diagnostics. The
[combined review](../evidence/all-study-review/README.md)
covers the four earlier campaigns: 120 accepted runs and 40 conditions. The
[compute-placement review](../evidence/estimated-compute/README.md) covers its
separate nine runs and three conditions.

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

The [boundary analysis](report/data/diagnostics_data.json) checks actual chunk
batch membership against FIFO windows in all 84 main-study runs. In the six
R1 width-four conditions, intermediate window ends account for 9–14 partial
batches per job and final partition ends for 8–12. These boundaries explain
where partial batches occur; their removal would not by itself establish a
runtime gain. The paper's native task timelines retain all three high-profile
scalar A/B repetitions and distinguish partition demand from worker completion.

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

The stopping analysis selects R1 scalar A at three GPUs and K=12 for each
profile. Between 77.1% and 91.7% of those final calls reach the 256-token cap
without EOS. Final outputs can be chunk or merge results, so their cap counts
are reported separately from stage totals. Width-four final-cap counts range
from 37 to 43 of 48 reports across its six workload/policy conditions. Counts
repeat within each condition. Reaching the cap does not prove an erroneous or
unfinished summary; complete source coverage does not establish semantic
adequacy under this generation budget.

Checks against the saved sources also establish concrete content errors. The
R1 scalar A output for `GAO_GAO-11-299` says the plan "fails to meet six out of six
legislative conditions," whereas the source meets four and partially meets two. This is a
one-chunk report with no merge. `GAO_GAO-14-417T` attributes the permanent
recovery-audit program to the wrong law and calls contractors beneficiaries'
primary contacts where the source says providers. `GAO_GAO-01-729` first notes
absent targets and then lists those activities among missed targets.

Complete source processing also loses central content in selected outputs.
`GAO_GAO-10-850` omits the source's reporting-system design lessons, and
`CRS_R41416` concentrates on appendix cases and ends `Convicted in February 200`.
These endings match accepted output hashes. The
[source/output locators](report/evidence-map.md#source-checked-summary-counterexamples)
identify the original records. These cases establish limitations without
estimating their prevalence, changing recorded scores, or resolving changed-text
semantic equivalence. Repeated identical text can repeat the same error.

## Combined review and rerun decision

All **120 accepted runs in the original four campaigns pass structural checks**, with no failed or retried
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

Across the original 120 accepted runs, time outside execution ranges from 36.23 to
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
Across the five campaigns, all 129 declared output comparisons pass structural
validation; 102 preserve identical text and 27 remain inconclusive. Every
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

## Estimated compute improves task balance without a consistent job-time gain

The [separate A/B/C campaign](../evidence/estimated-compute/README.md) contains
nine accepted runs on the original high workload, with three GPUs, K=12 and
scalar FP16 inference. Its fresh controls are separate from earlier A/B timings.
Every run processes the same 48 reports with 262 chunk calls and 45 merges,
generating 63,533 tokens. All nine declared output comparisons pass with
identical final summaries.

| Policy | R1 job time (s) | R2 (s) | R3 (s) | Task max/median range |
|---|---:|---:|---:|---:|
| A: equal count | 389.54 | 418.90 | 431.18 | 1.511–1.534 |
| B: token balanced | 388.08 | 398.24 | 390.13 | 1.131–1.154 |
| C: estimated compute | 385.36 | 394.52 | 397.97 | 1.058–1.071 |

C saves 1.07%, 5.82% and 7.70% against A. Against B, it saves 0.70% and 0.93%,
then takes 2.01% longer. Better calibration prediction and more even partition
durations therefore do not establish a consistent runtime gain over token
balancing. The held-out calibration screen uses four distinct reports, and one
long report accounts for 92.9% of its absolute-error reduction.

C's final-worker-only intervals are 6.772, 4.662 and 26.755 seconds. B's are
8.975, 22.894 and 10.881 seconds. The ordering reverses in R3, alongside the
runtime ordering. These native completion intervals describe the final worker
tail, not physical GPU idleness or a counterfactual scheduler benefit.
C's assignment phase takes 3.44–3.59 ms versus B's 0.61–0.70 ms; the millisecond
cost does not explain multi-second job differences. Time outside execution is
37.32–38.73 seconds across the campaign.

A's within-condition runtime range is 9.94%, versus C's 3.20% and B's 2.60%.
All timings remain included. There are no failed/retried Spark tasks or GPU-sample
errors, and all nine pre-run pool checks are retained. These snapshots cannot
establish continuously absent interference. No mandatory rerun or exclusion is
identified. The result supports retaining token balancing as the simpler
comparator; it does not establish a broader advantage for policy C.

## Chunk-size sensitivity and width-two batching

The [separate chunk-size cohort](../evidence/chunk-size-benchmark/README.md)
contains 27 accepted runs on the same high-profile 48 reports, policy B, three
GPUs and twelve partitions. Width-two paired speedups span 1.247–1.276 at
2,048 source tokens and 1.071–1.108 at 4,096. At 8,192 and 12,288, every pair
is slower with batching: speedups span 0.927–0.949 and 0.783–0.804.

Increasing scalar chunk size reduces median job time from 391.44 to 177.84 s,
but changes the processing graph: chunk/merge calls fall from 262/45 to 58/8
and generated tokens from 63,533 to 15,493. This is a whole-pipeline effect,
with different outputs, rather than a quality-preserving inference speedup.
The 12,288-token width-two condition reaches 7.45 GiB PyTorch reserved memory
and 7.64 GiB sampled device memory. The 16,384-token width-two condition has
one failed OOM attempt and two deferred repetitions, with no imputed values.
That failure batches two requests, containing 16,384 and 6,853 source tokens,
with padding to a common formatted length. It is a different shape from the
successful 32,000-token scalar input and sixteen 2,000-token requests below.
It does not establish a scalar context-length limit.

All 33 available output pairs pass structural validation but change text;
relative preservation remains inconclusive. Six of the 39 required pairs lack
a partner, leaving the overall acceptance status failed for incomplete evidence.
At the four complete sizes, batching changes 16, 16, 12 and eight summaries,
respectively. Repetitions within each condition preserve identical output sets.
ROUGE-1/2/L measure reference overlap, without establishing factual accuracy.

The third 2,048-token scalar and batched runs have final-worker-only intervals
of 80.0 and 63.3 s, compared with 3.0–12.9 s earlier. Their paired batching gain
remains positive. No accepted run has failed/retried Spark tasks or GPU sample
errors. These diagnostics do not identify contamination or justify removing
those timings; all are retained. The raw failed attempt and capacity evidence
remain separate from the accepted timing set.

## Sixteen short requests versus one long request

The [input-shape benchmark](../evidence/input-shape-benchmark/README.md)
contains nine accepted runs: three repetitions of 2,000-token chunks at widths
one and sixteen, and 32,000-token chunks at width one. It uses the same high
48-report workload, policy B, three GPUs, twelve partitions, FP16, a two-report
FIFO window and a 256-token output allowance per request.

| Source tokens / requested width | Median job time (s) | Observed range (s) | Chunk / merge calls | Generated tokens |
|---|---:|---:|---:|---:|
| 2,000 / 1 | 384.57 | 384.17–388.90 | 267 / 45 | 63,580 |
| 2,000 / 16 | 221.50 | 217.02–222.57 | 267 / 45 | 63,429 |
| 32,000 / 1 | 160.01 | 159.90–160.85 | 50 / 2 | 12,019 |

Within matched repetitions, widening the short-input batch gives 1.734–1.772
complete-job speedup over short scalar execution. The long scalar condition
gives 2.388–2.430 over that same baseline. Dividing wide-batch time by long-scalar
time gives 1.357–1.391. The long-input result changes the processing graph and
generated work; it does not establish a quality-preserving inference speedup.
Width sixteen also underfills: 267 chunk requests form 32 physical batches,
with mean width 8.34375 and only five full batches in each repetition.

Median complete-job throughput is 0.1248, 0.2167 and 0.3000 reports/s for
short scalar, short-wide and long scalar input, respectively. The corresponding
rates are 149.8, 260.0 and 360.0 reports per allocated GPU-hour. Generated-token
rates are 165.3, 286.4 and 75.1 tokens/s: the fastest document completion
condition generates less text. These rates include preparation and model
startup; they do not measure GPU-kernel throughput. Exact per-run values and
observed ranges are retained in the shared input-shape data and throughput table.

Memory ordering depends on the metric and repetition. Maximum worker PyTorch
reserved memory is 6.666, 6.666 and 7.141 GiB for width sixteen, versus 6.912 GiB
in each long-scalar run. The width-sixteen third run's sampled device peak is
6.868 GiB. Reserved memory includes allocator cache; one-second device samples
can miss instantaneous peaks. These records do not establish a uniform memory
advantage for either shape.

All nine required output comparisons pass structural checks but change text.
Widening the short-input batch changes 19 of 48 final summaries; long scalar
execution changes 45 relative to either short-input condition. Output sets are
identical across the three timings within each condition, so timing repetitions
are not independent quality samples. Relative preservation remains inconclusive;
ROUGE overlap does not establish factual accuracy or equivalence.

All nine timings remain included. There are no failed or retried Spark tasks or
GPU-sample errors. Within-condition job-time ranges are 0.59%–2.51% of their
medians. This variation alone identifies no mandatory rerun or exclusion. The
[`input-shape-comparison` figure](report/figures/input-shape-comparison.pdf) and
[shared data](report/data/input_shape_data.json) retain every repetition.

## Input-shape and larger scalar calibration

The [input-shape calibration](../evidence/input-volume-calibration/README.md)
contains nine single-run configurations on sixteen disjoint reports. At 2,048
tokens, complete-job time is 179.58 s at width one, 108.90 s at width six and
112.87 s at width eight. The last condition has mean actual width 5.45. These
observations describe batch underfilling and diminishing timing gains in this
sample, without establishing a statistically supported ordering of six and eight.
Larger scalar chunks also change chunk/merge work and final text. All twelve
required output pairs pass structural checks but remain inconclusive for
preservation.

A [separate scalar calibration](../evidence/large-scalar-calibration/README.md)
uses a fresh 16,384-token control and the same sixteen reports. Times are
98.29 s at 16,384, 96.00 s at 18,000, 96.68 s at 20,000 and 96.73 s at 24,000.
Each larger size changes four summaries. Mean ROUGE-L is 0.21125 for the control
and 0.20164, 0.21032 and 0.20076, respectively. All three output pairs are
structurally valid, but preservation remains inconclusive. These single timings
cannot establish the best length or larger-corpus throughput.

[Synthetic scalar checks](../evidence/large-scalar-capacity/README.md) pass at
all three larger sizes on every GPU, including forced full output and the
longest scalar merge. At 24,000, chunk reserved memory peaks at 5.648 GiB and
merge reserved memory at 7.254 GiB. This does not reverse the separate width-two
OOM or demonstrate a throughput benefit from filling memory. All thirteen
calibration timings remain outside the accepted benchmark evidence. The earlier
156-run scope predates the separate nine-run input-shape benchmark.


## Placement on 1,000-report natural workloads

The [AF checkpoint](../evidence/af-natural/README.md) retains all 54 accepted
jobs from three natural draws, A/B placement and K=3/12/48. Each job processes
1,000 unchanged reports on three GPUs with 2,048-token chunks and maximum
width four. The draws overlap in 62–68 reports pairwise; their union has 2,808
reports. This is a separate cohort from the earlier scalar scaling studies.

Across the 27 same-K A/B pairs, B saves **−0.88% to +2.04%** of complete-job time.
Twenty-one pairs favor B; seven of nine draw-by-K cells have positive paired
medians. More partitions do not consistently improve throughput. Condition
medians span **254.82–262.24 reports per allocated GPU-hour**, using
`3600 * 1000 / (3 * complete_job_seconds)`. Source-token rates span 2,173–2,235/s
at condition medians. These rates include preparation and startup, and do not
measure GPU-kernel throughput. Fixed p=3 provides no new scaling efficiency.

Within-condition timing ranges are **0.10–2.59%** of their medians. All accepted
timings remain included; the two interrupted attempts have successful retries.
No observation requires replacement on these ranges alone. Pair starts are
1.31–1.92 hours apart, so small effects remain exposed to temporal confounding.
The longer workload has narrower observed timing ranges than some earlier
runs, but changed workloads and batching prevent attributing this to report
count alone.

The Spark repartition/document-execution stage occupies 98.77–98.86% of
complete-job time. Other measured phases total 53.71–57.21 s per job, including
preparation and startup. Controller validation, collection and offline scoring
are outside that clock.

Native tails describe some differences: at AF03/K3, A's median final-worker-only
interval is 147.48 s versus 3.22 s for B. Other cells do not uniformly improve.
This does not measure physical GPU idle time or establish a counterfactual
runtime saving. [Placement](report/figures/af-placement.pdf),
[throughput](report/figures/af-throughput.pdf) and
[tail figures](report/figures/af-tails.pdf) preserve every timing repetition.

All **63 declared output comparisons** pass structural checks and change
**164–197 of 1,000 summaries**: 27 same-K A/B pairs plus 36 within-policy K3-to-K12
or K3-to-K48 pairs. Paired mean ROUGE-L changes range from −0.000809 to +0.000374.
Within each condition, the three timing repetitions have identical summary
hashes and scores. They are not independent quality samples. Output preservation
remains **inconclusive**; small mean overlap differences do not establish semantic
equivalence, and factual consistency is unmeasured for these draws.
The [quality figure](report/figures/af-quality.pdf) retains all declared pairs.

## Nebula: input shape on 500 reports at 256 tokens

The [completed single-GPU study](../evidence/nebula-input-shape/README.md)
contains all 33 planned runs: eleven conditions, three timings each. Every job
uses the same 500 natural reports, totaling 5,276,717 source tokens. The model
is Qwen2.5-1.5B-Instruct, FP16/SDPA, on one RTX PRO 6000 Blackwell Max-Q GPU.
Placement B, K=12, the two-report FIFO window and scalar merges stay fixed.
Short chunks use S=2,048 at widths 1/2/4/8/12/15; scalar limits are
2,048/4,096/8,192/16,384/24,576/30,720. Both arms share S=2,048, width one.

| Condition | Median job time (s) | Paired speedup | Source tokens/s | Generated tokens/s | Generated tokens |
|---|---:|---:|---:|---:|---:|
| 2,048 × 1 | 4,385.69 | 1.000 | 1,203.2 | 162.0 | 710,498 |
| 2,048 × 15 | 1,935.85 | 2.264–2.285 | 2,725.8 | 368.2 | 712,863 |
| 30,720 × 1 | 1,157.81 | 3.785–3.829 | 4,557.5 | 108.5 | 125,582 |

Rates divide by complete-job time, including preparation and initialization.
Speedups pair repetitions; other table values are medians. The
[figure](report/figures/nebula-input-shape.pdf),
[full condition table](report/tables/nebula-input-shape.tex) and
[shared data](report/data/nebula_data.json) retain all eleven conditions.

Batching retains 2,837 chunk calls and 494 merges. The longest scalar setting
uses 515 chunk calls and fourteen merges, generating 82.3% fewer tokens than
baseline. It completes reports faster while producing fewer generated tokens
per complete-job second. This is a configuration effect with different chunk
boundaries and output allowances, rather than equivalent inference work.

At requested width fifteen, mean physical chunk width is 9.36 and only 20.1%
of chunk batches are full. Padding accounts for 8.87% of input slots; 18.36%
of generation slots are inactive after EOS. Width twelve to fifteen reduces
paired runtime by only 2.18–2.77%. Peak reserved memory is 6.45 GiB at width
fifteen and 7.56 GiB for the longest scalar input. These eleven configurations
complete without OOM. Sampled mean GPU utilization is 92.7–93.1% at width
fifteen; it does not measure useful token throughput or establish full batching.

Within-condition job-time coefficients of variation are 0.11–0.53%. All runs
succeed in their first attempt, and none is excluded. These timings are tightly
grouped, but the changed hardware and workload prevent attributing stability
relative to earlier 48-report measurements solely to document count.

All 45 declared output pairs pass structural checks and change text. Batching
changes 210–238 of 500 summaries; longer chunks change 494, and matched
long-scalar/short-batch pairs change 495. Each condition repeats identical text
and ROUGE scores across its three timings. Mean ROUGE-L is 0.18127 at baseline,
0.18211 at width fifteen and 0.19437 at the long endpoint. Preservation remains
inconclusive under the saved rule. Reference overlap does not establish factual
accuracy or equivalence. One GPU throughout supplies no GPU-count scaling
efficiency estimate or causal cross-hardware comparison.

### Saved-summary quality checks

The [local ending screen and source checks](../evidence/nebula-input-shape/quality-review/README.md)
use the saved 1.5B outputs and original reports. All 33 accepted output sets
match their saved source/reference and summary hashes. Each condition repeats
identical text, so ending counts use R1 once per condition. The 5,500
condition-document pairs cover the same 500 reports under eleven settings;
they are not independent source samples.

| Condition | Final call reaches 256-token cap | Cap and no terminal punctuation |
|---|---:|---:|
| 2,048 × 1 | 427/500 (85.4%) | 407/500 (81.4%) |
| 2,048 × 15 | 429/500 (85.8%) | 404/500 (80.8%) |
| 30,720 × 1 | 378/500 (75.6%) | 354/500 (70.8%) |

The [full screen](../evidence/nebula-input-shape/quality-review/screen.json)
retains all eleven conditions. These are final chunk or merge calls selected
from the saved graph, not totals over intermediate inference calls. A cap hit
and an absent sentence-ending mark are screening indicators, not confirmed
unfinished-output rates. Complete bullet items can lack punctuation, and an
output can reach the cap at a complete sentence.

The [source-checked cases](../evidence/nebula-input-shape/quality-review/cases.json)
establish specific defects:

- **Factual changes:** the width-fifteen `GAO_GAO-16-239` output changes a
  reduction of 40 aides to **40 percent** and says the requirement was not
  addressed. The source includes the reduction among addressed requirements.
  The width-fifteen `CRS_RL33551` output says **H.R. 5576 was signed into law**;
  the source says action on that bill was not completed and identifies
  H.J.Res. 20 as the enacted funding measure (NQ01–NQ02).
- **Unfinished text:** `GAO_GAO-14-699` stops after `if the project is` under
  widths one and fifteen. The scalar S=30,720 `CRS_R45182` output stops inside
  `**Elig`. Both selected final calls reach the cap without EOS (NQ04–NQ05).
- **Central omissions despite EOS:** the width-one `CRS_RL33551` output
  covers only additional Cuba resources, while the width-fifteen `CRS_R42455`
  output concentrates on superconducting magnetic energy storage (SMES)
  instead of the report's broader energy-storage scope. Their final merges
  reach EOS after 58 and 190 generated tokens,
  respectively (NQ03, NQ08).

The checks also retain a supported claim from a short report (NQ06) and an
unresolved ending flag (NQ07). In particular, the long-input `GAO_GAO-14-699`
ending about a comprehensive policy can stand as a grammatical clause; its
cap and punctuation flags alone do not establish that it is unfinished.

These cases establish that accepted execution can produce factual errors,
unfinished text or important omissions. They also show that changed text can
alter factual content. They do not estimate defect prevalence, establish an
overall quality ranking or attribute every error to batching. Original timing,
ROUGE and acceptance records remain unchanged. Performance comparisons remain
valid under the declared generation budget; a blanket quality-preserving
speedup claim is unsupported.

### Output-budget calibration on 24 reports

The [checked comparison](../evidence/nebula-output-budget/comparison.json)
retains eighteen completed pilots: both models at output caps of 256, 512 and
1,024 on the same 24 reports, disjoint from the 500-report evaluation set.
Each condition runs once. Placement B, the physical Nebula GPU, K=12, FP16,
prompts and the two-report FIFO window stay fixed. The cap applies to both
chunk and merge calls. All original archives and summary hashes are verified.

| Model | Source limit × width | Cap hits: 256 | 512 | 1,024 | ROUGE-L: 256 | 512 | 1,024 |
|---|---|---:|---:|---:|---:|---:|---:|
| 1.5B | 2,048 × 1 | 19/24 | 11/24 | 2/24 | 0.19683 | 0.21410 | 0.20871 |
| 1.5B | 2,048 × 15 | 18/24 | 11/24 | 2/24 | 0.19691 | 0.21141 | 0.20878 |
| 1.5B | 30,720 × 1 | 15/24 | 7/24 | 4/24 | 0.20371 | 0.20713 | 0.19892 |
| 7B | 2,048 × 1 | 20/24 | 8/24 | 2/24 | 0.19408 | 0.20530 | 0.20164 |
| 7B | 2,048 × 15 | 19/24 | 9/24 | 1/24 | 0.18832 | 0.20515 | 0.20464 |
| 7B | 30,720 × 1 | 14/24 | 2/24 | 0/24 | 0.19559 | 0.20822 | 0.20830 |

Increasing 256 to 512 improves all ROUGE-1/2/L means. Increasing 512 to 1,024
reduces final cap hits in every configuration, but ROUGE-L falls in five of
six, with changes from −0.00821 to +0.00009. Cap hits are stopping outcomes,
not unfinished-output rates. [Selected checks](../evidence/nebula-output-budget/cases.json)
show that the 1.5B `CRS_R42639` and 7B `CRS_R42395` short scalar outputs reach
EOS at 1,024 after ending mid-clause at 512 (NB01–NB02). A 7B short scalar
output still ends with `acknowledges various contributors to the` at the
larger cap (NB03). The 1.5B long scalar `CRS_R44388` output repeats an incorrect
claim of $10 million annually for CIG thirteen times; the source describes a
$2.3 billion annual authorization subject to appropriation (NB04). These
examples do not estimate defect prevalence or establish overall quality rankings.

All six model/budget groups pass their synthetic capacity checks. At 1,024,
maximum reserved peaks across actual pilot shapes are 6.51 GiB for 1.5B and
21.73 GiB for 7B. Job times rise by 18–41% for 1.5B and 7–20% for 7B relative
to 512. These are descriptive single timings, and collection can overlap later
pilots. Short-input generated work increases by 19–21% for 1.5B and 5–8% for
7B. The short merge graph also changes from twenty to twenty-two calls.

**Selected common benchmark cap: 1,024 tokens**, with a 31,687-token merge-source
ceiling, a 32,768-token context and natural EOS. This reduces clipping within
the tested memory capacity. It does not maximize ROUGE-L or guarantee factual
accuracy, and more allowance can prolong repetition. Merge fan-in is thirty,
versus sixty-two at 512. The completed 33-job, 500-report benchmark retains its
256-token cap and original results; its speedups cannot be assumed for the new
budget. The completed 1,024-token cohort is analyzed separately below.
The [evidence map](report/evidence-map.md#nebula-output-budget-e23)
records both pilot screens and their interpretation limits.

## Nebula: 1,024-token input-shape follow-up

The [separate completed cohort](../evidence/nebula-input-shape-1024/README.md)
contains 33 successful first attempts with no exclusions. The same eleven
shapes and three timings reuse the same 500 reports and physical GPU as the
256-token cohort. Model revision, FP16/SDPA, placement B, K=12, the two-report
FIFO window, scalar merges and greedy natural-EOS generation stay fixed.
The output cap is now 1,024 and the merge-source ceiling is 31,687, compared
with 256 and 32,000 in the earlier cohort. Short-input merge calls increase
from 494 to 496. These are two separately executed configurations, not an
isolated causal estimate of the cap change.

| Condition | Median job time (s) | Paired speedup | Source tokens/s | Generated tokens/s | Generated tokens |
|---|---:|---:|---:|---:|---:|
| 2,048 × 1 | 7,190.15 | 1.000 | 733.9 | 164.4 | 1,181,753 |
| 2,048 × 15 | 4,943.76 | 1.450–1.465 | 1,067.3 | 239.4 | 1,183,614 |
| 30,720 × 1 | 2,178.91 | 3.290–3.325 | 2,421.7 | 113.3 | 246,834 |

Speedups divide each repetition's own short scalar complete-job time by its
candidate time; rates retain preparation and initialization in the denominator.
The [throughput figure](report/figures/nebula-input-shape-1024.pdf) and
[full condition table](report/tables/nebula-input-shape-1024.tex) retain all
33 timings. Within-condition job-time CV is 0.08–0.66%. Three timings of one
fixed manifest do not estimate variation across independent workloads.

Widening preserves 2,837 chunk calls and 496 merges, with 0.16% more generated
tokens at width fifteen. The long endpoint uses 515 chunk calls and fourteen
merges and generates **79.1% fewer tokens** than baseline. Its lower complete-job
time is a pipeline configuration effect with a different call graph and output
work. It does not measure faster execution of equivalent inference work.

Requested width fifteen still yields mean physical width **9.36**, with 20.1%
full chunk batches and 8.87% padded input slots. Width twelve to fifteen saves
only 0.03–0.90% in paired job times. Sampled mean GPU utilization is 94.2–94.5%
at width fifteen; high utilization does not imply full batches. Maximum reserved
allocator peaks are 6.45 GiB for width fifteen and 7.56 GiB for the long endpoint.
The [occupancy figure](report/figures/nebula-1024-occupancy.pdf) retains all
three repetitions. At width fifteen, **55.14% of chunk generation slots are
inactive after EOS**, compared with 18.36% in the earlier cohort. The counter
is inactive slots divided by generated tokens plus inactive slots. It describes
stopped sequences within tensor batches, not physical GPU idle time. This
observation accompanies the smaller batching gain; the separate cohorts do
not isolate its causal contribution.

All 45 required pairs pass structural validation and change text. Width fifteen
changes 294/500 summaries relative to its scalar baseline; the long endpoint
changes 494/500. Mean ROUGE-L is 0.20684, 0.20709 and 0.21317 for the three
listed conditions. Identical timing repetitions are counted once for quality.
Small mean overlap differences do not establish equivalent meaning. The original
analysis supplies no calibrated factual-consistency decision; the separate pilot
below adds exploratory automated scores. Relative output preservation remains
**inconclusive**.

The saved final-call screen counts 98/500 baseline cap hits, 98/500 at width
fifteen and 35/500 at the long endpoint. Among these, 97, 94 and 32 respectively
lack terminal punctuation. The corresponding earlier 256-token counts are
427, 429 and 378 cap hits. The [paired-speedup and stopping figure](report/figures/nebula-1024-speedup-stopping.pdf)
shows the new cohort's outcomes; the [screen](../evidence/nebula-input-shape-1024/quality-review/screen.json)
retains all eleven conditions and original input hashes. These are final planned
calls, not totals over intermediate calls. A cap hit or missing punctuation is
a screening flag, not a measured unfinished-output or factual-error rate.

The observed batching ratios are smaller than the earlier 256-token cohort's
2.264–2.285, while the long-scalar endpoint remains faster than both short
configurations. Each cohort keeps its own baseline. Output allowance, merge
ceiling, graph and generated work differ across the cohorts; these observations
do not isolate one mechanism. The completed 7B comparison is reported separately
below.

### Automated source-consistency pilot

The [automated 24-report pilot](../evidence/nebula-quality-metric-1024/README.md)
uses a uniform sample without replacement, seed 852504, from the 500-report
1.5B evaluation cohort. R1 short scalar, width-fifteen and longest-scalar outputs
supply 72 memberships and 63 unique source/summary combinations. All score
successfully. Identical text across timing repetitions does not add independent
quality samples. Local CPU scoring follows the benchmark and is outside its
job-time measurements.

| Setting | Mean LongDocFACTScore/BARTScore | Mean paired change | Evaluator truncation |
|---|---:|---:|---:|
| 2,048 × 1 | -4.57231 | 0.00000 | 9/24 |
| 2,048 × 15 | -4.59283 | -0.02052 | 9/24 |
| 30,720 × 1 | -4.57071 | +0.00160 | 9/24 |

Paired changes subtract each report's baseline score. Higher, less-negative
values indicate greater model-estimated source consistency; they are not
probabilities or factual-error percentages. The descriptive score differences
have no calibrated GovReport quality-pass threshold and do not establish
condition rankings, equivalence or noninferiority.

Twenty-four of the 63 unique evaluations truncate at least one source sentence
in the embedding model, affecting nine reports per setting. No summary embedding,
BART source candidate or BART target is truncated. All observations remain
included. The retained backend pins model revisions, software versions and the
128-token embedding and 1,024-token BART limits. These evaluator limits are
separate from the summarizer's output allowance.

This pilot evaluates only 1,024-token outputs and supplies no factual-quality
comparison against 256 tokens. It includes no independent human validation or
comprehensive content-coverage measurement. The original frozen benchmark
verdict remains inconclusive.

## Matched 1.5B and 7B model cohorts

The [checked model comparison](../evidence/nebula-model-comparison/README.md)
contains all 66 timings, eleven conditions per model and three repetitions.
The cohorts match on the ordered 500 source/reference pairs, 5,276,717 source
tokens, physical GPU, FP16/SDPA, B placement, K=12, two reports in flight,
scalar merges, 1,024-token output cap and 31,687-token merge-source ceiling.
Every frozen configuration field other than model name and revision matches
within a shape. Each cohort keeps its own run order and paired scalar baseline.
The models ran at different times and differ in architecture and generated
lengths; cross-model ratios of medians are descriptive.

| Model and shape | Median job seconds | Own-model paired speedup | Generated tokens | Peak reserved GiB | Final cap hits |
|---|---:|---:|---:|---:|---:|
| 1.5B, 2,048 × 1 | 7,190.15 | 1.000 | 1,181,753 | 5.37 | 98/500 |
| 1.5B, 2,048 × 15 | 4,943.76 | 1.450–1.465 | 1,183,614 | 6.45 | 98/500 |
| 1.5B, 30,720 × 1 | 2,178.91 | 3.290–3.325 | 246,834 | 7.56 | 35/500 |
| 7B, 2,048 × 1 | 14,401.54 | 1.000 | 951,694 | 16.24 | 15/500 |
| 7B, 2,048 × 15 | 8,206.18 | 1.754–1.756 | 951,235 | 21.92 | 22/500 |
| 7B, 30,720 × 1 | 4,576.06 | 3.146–3.152 | 184,887 | 23.69 | 0/500 |

The [performance graph](report/figures/model-comparison-performance.pdf) retains
all timings. The 7B model takes 1.660–2.213 times the 1.5B median in every
matched condition. It benefits more from short-input batching, but that larger
relative gain does not reverse the absolute time ordering. Width twelve to
fifteen reduces median time by only 0.20% for 1.5B and 0.18% for 7B. Three
timings, including overlapping observed ranges, do not establish a material
benefit beyond width twelve. Within-condition time CV is 0.08–0.66% for 1.5B
and 0.02–0.17% for 7B; these are repeated timings of fixed work, not workload
or execution-date replications.

Long scalar input gives both models their shortest observed jobs, alongside
79.1% and 80.6% fewer generated tokens. Chunk/merge calls fall from 2,837/496
to 515/14. The [work and memory graph](report/figures/model-comparison-work-memory.pdf)
therefore describes changed pipeline work, not an equivalent-output throughput
comparison. At width fifteen both models realize mean chunk width 9.36 and
20.1% full batches. EOS-inactive generation slots are 55.1% for 1.5B versus
37.5% for 7B; these counters do not measure physical GPU idle time. The
[driver phases](../evidence/nebula-model-comparison/driver-phases.csv) place
preparation and initialization below 2% of endpoint job times. Model loading
is about 2 versus 8 seconds, so it does not explain the thousands-of-seconds
cross-model gap. Summed generation work and nested initialization timers are
not added to the top-level phases.

The [output graph](report/figures/model-comparison-output.pdf) shows fewer
final cap hits for 7B but lower ROUGE-L in all eleven conditions. Baseline
ROUGE-L means are 0.20684 for 1.5B and 0.20486 for 7B; at the long endpoint
they are 0.21317 and 0.20912. Each condition's text and scores repeat identically
across the three timings and are counted once. Both models pass all 45
structural output comparisons; preservation stays inconclusive. Stopping flags
and reference overlap do not rank factual accuracy, coverage or semantic
quality. The 24-report automated source-consistency pilot covers only 1.5B.

The supported conclusions concern tradeoffs. The 1.5B checkpoint offers lower
observed latency and memory demand. The 7B checkpoint benefits more from short
batching and reaches the final cap less often. Both benefit in job time from
longer scalar inputs while producing much less intermediate output. A model or
shape choice on quality grounds requires matched factuality and coverage
measurements. These single-GPU results do not extend the distributed placement
or multi-GPU scaling claims to 7B, and they do not isolate parameter count.

### Source-length and batching traces

The [local trace analysis](../evidence/nebula-trace-analysis/README.md) verifies
198 raw traces from these 66 runs, reconstructs 33,000 report timings and
reconciles logical work and unique tensor-batch timers with accepted metrics.
The three timings are collapsed per report before describing source-length
groups. All 500 reports are reused across conditions; neither the timing
repetitions nor the 11,000 report/condition records are independent source
samples. Report latency runs from worker-side document start to completion,
excludes initialization and overlaps other in-flight reports.

At 2,048×15, median paired report-latency ratios relative to the same model's
2,048×1 run increase from 1.444× in the shortest source third to 1.575× in the
longest third for 1.5B, and from 1.719× to 1.914× for 7B. Ratios pair the same
report and timing repetition before taking medians. The groups contain 166,
167 and 167 reports. Median chunk-width exposure rises from 7.00 through 9.00
to 12.67 in both models. Longer reports have more available chunk work under
the fixed FIFO and two-report policy, but these associations do not isolate a
causal scheduling or length effect. The
[source-length figure](../evidence/nebula-trace-analysis/figures/trace-source-length.pdf)
retains the latency and generated-work distributions.

The [batching figure](../evidence/nebula-trace-analysis/figures/trace-batching.pdf)
counts each shared tensor batch once. Observed mean chunk width rises from
8.34 at requested width twelve to 9.36 at width fifteen, while the fraction
of full chunk batches falls from 29.7% to 20.1%. Chunk generation timers shrink
with wider batches, but scalar merges remain roughly constant. At width
fifteen, scalar merges account for 37.8% of generation time for 1.5B and
45.5% for 7B, compared with 25.6% and 25.7% at width one. These counters are
consistent with diminishing gains from wider chunk batching, without proving
the cause of the plateau. EOS-inactive slots remain logical counters rather
than measured device idle time.

At 30,720×1, only 14 of 500 reports require a merge, compared with 494 at
2,048×1. The scalar-merge generation share falls to about 1.9–2.0%, alongside
the already observed 79–81% reduction in generated tokens. The shorter jobs
execute fewer calls and a different summarization graph; this does not isolate
a fixed-work throughput improvement. Final stopping flags by source length
remain separate from factual accuracy and human completeness judgments.

## Experiment 9 in relation to the selected batching studies

The [reviewed comparison](../research/experiment9-nebula/comparison.md) and
[conclusions](../research/experiment9-nebula/conclusions.md) use only the
completed 1.5B/7B cohorts above. The [matrix](../research/experiment9-nebula/experiment-matrix.md)
retains fifteen experimental subsets from those cohorts and four related
works, with source versions, controls, baselines and timing boundaries.

Parrot's parallel-map/dependent-reduce evaluation provides the closest
application graph. Its engine-capacity and task-objective changes differ from
our fixed Transformers width sweep. The ACL Energy Considerations study
supplies controlled length/batch and backend comparisons, mainly through
energy plots. BatchLLM combines prefix reuse, request reordering, token batching
and attention changes; its 3.2× heavy-tail ratio is a full-engine result, while
the token-batching toggle gives derived changes of +2.59%/+3.80% from rounded
table entries. The full Ifath/Haque arXiv v1 measures chain workflows on an
A100-40GB, with ten repetitions and an OOM boundary at request width 32.
These measurements do not supply a common performance baseline for our jobs.

The supported configuration tradeoff is specific. Width twelve to fifteen
reduces median time by 0.198%/0.181% for 1.5B/7B, while reserved memory rises
from 6.123 to 6.447 GiB and 20.418 to 21.924 GiB. Mean width 9.36 and scalar
merge timer shares 37.8%/45.5% are consistent with the plateau, without
isolating its cause. The long-scalar speedups accompany 79.1%/80.6% less
generated work and a changed merge graph. The stronger relative batching
response of 7B coexists with longer absolute time and greater memory demand.

The contribution is a matched application-level characterization of natural-EOS
fixed-membership batching and application chunks, with linked runtime and work
traces. It complements the selected engine/application studies without
establishing cross-system superiority, a new batching algorithm or distributed
scaling. Existing ROUGE and output-preservation decisions retain their scope.
The report's related-work table and discussion, and the presentation's dedicated
comparison, conclusions and references slides, use this interpretation.
