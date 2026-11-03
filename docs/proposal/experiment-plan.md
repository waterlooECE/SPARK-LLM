# Experiment plan

This plan defines the selected follow-up to the [proposal](proposal.md), using
the limitations of the [completed studies](../findings.md). It tests placement
on larger natural workloads with competitive Spark partition counts. Conditional studies
below address separate claims and are outside its 54-run allocation.

The exact source-only workload manifests are retained under
[`configs/workloads/af/`](../../configs/workloads/af/). They contain ordered source
IDs, source/reference hashes and exclusion hashes, without report text or local
paths. This document and those inputs preserve the selected decisions from the
methodology reviews. Team members do not need the ignored review folders.

## Selection and rationale

The completed studies establish performance on their fixed workloads. Their
main limits are the small number of workload selections, the single equal-count
assignment seed and the separation of some historical controls from treatments.
The competitive K=3 equal-count result also limits a broad claim based only on
K=12. Fresh natural workloads and matched K controls address these gaps together.

The next question is: **On substantial natural workloads, how does token-balanced
placement change complete-job time relative to equal-count placement at the same
Spark partition count?** More partitions may reduce terminal imbalance through
native dispatch, while changing the requests available for batching. A smaller
placement benefit, a slowdown or an inconclusive comparison is a valid outcome.

The completed nine-run comparison of 2,000-token inputs at widths one/sixteen
and 32,000-token scalar inputs supplies separate input-shape evidence. Its nine
declared output comparisons and work-aware analysis precede another operating
point selection. It reuses the original 48-report high workload and adds no new
workload selection. The [input-volume guide](../guides/input-volume.md) describes
that comparison; no repetition of its grid is included here.

## Workloads

AF01–AF03 are separate seeded samples of 1,000 unchanged reports from the fresh
GovReport training-source pool. Sort records by document ID and retain the first
representative per nonempty source text, then exclude all 24 calibration and
285 previously benchmarked
source hashes. The resulting pool contains 17,195 distinct sources. The latest
nine-run study uses already excluded sources, so it does not change this pool.

Sort eligible IDs before sampling without replacement within each draw. Shuffle
each selected manifest with its separate source-order seed. Preserve the saved
realizations, including their lengths and source composition.

| Workload | Reports | Source tokens | Chunk/merge calls | Sampling seed | Source-order seed |
|---|---:|---:|---:|---:|---:|
| [AF01](../../configs/workloads/af/af01.json) | 1,000 | 10,341,720 | 5,560/984 | 852101 | 852201 |
| [AF02](../../configs/workloads/af/af02.json) | 1,000 | 10,452,540 | 5,608/989 | 852102 | 852202 |
| [AF03](../../configs/workloads/af/af03.json) | 1,000 | 10,138,606 | 5,453/989 | 852103 | 852203 |

The [calibration guard](../../configs/workloads/af/calibration-source-guard.json)
retains all 24 excluded calibration sources. Each AF manifest also records the
285 benchmark source hashes, the corpus-index checksum and its two selection
seeds. The historical `source_pool_verification` field names the review receipt
from which the selection was checked; it is provenance metadata, not an input
needed to load these manifests. Membership and source order replay exactly
against the pinned corpus index. The maintained
[source-selection replay](../guides/data-preparation.md#fresh-natural-workloads)
independently derives the exclusion sets from retained evidence and verifies
the saved selections and order without changing the manifests.

These draws contain 2,808 distinct sources in total. Pairwise overlaps are 64
for AF01/AF02, 68 for AF01/AF03 and 62 for AF02/AF03. Preserve these overlaps in
quality analysis and uncertainty statements. Three workload realizations and
their repeated timings do not establish a population-wide placement advantage.
The fixed A assignment seed is 42; this study does not test assignment-seed
robustness.

## Primary configuration matrix

Every row uses **three GPUs, 2,048 source tokens per chunk and chunk batch width
four**. A means equal document count; B means source-token balancing. Each A/B
pair uses the same ordered reports and the same K.

| Workload | Spark partitions K | Placement | Distinct conditions | Paired timing blocks | Complete jobs |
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

Each complete job processes all 1,000 reports in its manifest. This is an initial
descriptive study with three timing repetitions per condition. The 54 jobs are
neither 54 independently sampled workloads nor a guaranteed sample size for a
specified effect.

Use the existing paired-order generator with run-order seed **852401**. Within
each repetition, randomize the nine workload/K blocks and A/B order inside each
block. Keep each pair adjacent and freeze the full order before timing. Record
actual timestamps and hardware identities. Later campaigns need fresh relevant
controls; historical times do not become contemporary by sharing a repetition
number. Cross-K partners share a repetition but are not necessarily adjacent;
retain their actual gaps when interpreting K effects.

## Shared controls and execution requirements

| Control | Setting |
|---|---|
| Dataset | GovReport `plain_text`, training revision `32feeaede49fed993aef070bc4da09263fd0429a` |
| Model and tokenizer | Qwen2.5-1.5B-Instruct, revision `989aa7980e4cf806f80c7fef2b1adb7bc71aa306`; FP16, SDPA |
| GPU execution | Three RTX 3070 GPUs; one task slot and one persistent complete replica per GPU within each job |
| Document execution | Document-owned; source chunks and ordered merges stay in the document's partition task |
| Batch formation | Left padding, FIFO, at most two admitted reports, zero intentional wait; requested width four |
| Generation | Fixed prompts/template, greedy natural EOS, maximum 256 generated tokens per request |
| Merging | Width one, fixed source-derived recursion, fan-in 124, 32,000-token payload limit |
| Cache and startup | Pinned local assets, fresh model initialization per job with one declared scalar warmup; no completed-summary reuse |
| CPU and runtime | One task core and one PyTorch thread per replica; pinned versions and lockfile from the proposal |
| Timing | Configuration/raw preparation through written accepted summaries and trace checks; shutdown and offline scoring follow |

Freeze exact assignments and **63 required output pairs** with the campaign:
27 same-K A/B pairs and 36 same-policy K=3 versus K=12/48 pairs. Declare six
four-condition K groups, one per workload and K contrast; deduplicate their
shared A/B partners. All comparisons reuse the same 54 jobs. Changed batch
partners can change text and generated work even though the prescribed source
graph is fixed, so the endpoint remains a whole-pipeline effect.

The [campaign template](../../configs/experiments/natural-partition.example.toml)
declares all 18 conditions and six fixed-width-four K groups. Validation keeps
the other inference and execution controls matched; reporting retains achieved
batch widths, generated work and actual same-K and cross-K start-time gaps.
The [pair declaration command](../../scripts/declare_partition_pairs.py) derives
all 63 unique required pairs from the frozen plan, including missing partners.
Save its output outside the frozen campaign before timing and supply it to the
existing offline quality validator. Omitting groups or missing results must not
silently reduce the required comparison set.

The template references the
[analysis protocol](../../configs/experiments/natural-partition-analysis.json).
The freezer preserves its exact bytes under `inputs/analysis/`, records its
path and checksum in `plan.analysis_plan`, and verifies it with the other
campaign inputs. The protocol fixes three descriptive repetitions, the paired
estimands and aggregation rules. It retains failures and declares stopping
independently of observed outcomes. Its initial 16-hour execution window need
not complete the 54-job study; resume the remaining frozen order and report
incomplete cells explicitly.

Execution requires source-selection replay and a bounded preparation/RAM and
serialization check on the actual manifests. Reuse capacity evidence after
checking inference source, padded shapes and GPU identities. Additional GPU
checks cover only missing compatibility evidence; a fresh calibration matrix is
not automatic. The [calibration guide](../guides/calibration.md) defines proof
scope, and the [operating guide](../guides/reproducing-experiments.md) covers
deployment and per-run local collection.

Measure preparation and phase demand on the retained manifests before setting
the execution budget.

## Team execution sequence

For reproducing completed results, use the
[operating guide](../guides/reproducing-experiments.md), which defines the shared
`.env` settings and Make commands for connection, deployment, collection and
chart generation. Use the saved configuration and frozen source for each
completed cohort; the AF inputs define a different study.

Before launching AF, the campaign must satisfy the following sequence:

1. Run `scripts/replay_source_selection.py` as described in the data-preparation
   guide. Retain its receipt for the pinned source index, independent exclusion
   sets, exact ordered records, statistics and cross-workload overlaps.
2. Freeze the linked template and analysis protocol with a local base
   configuration for the booked pool. Check its six fixed-width-four K groups,
   full 54-run order and 63 unique required output pairs. When relocating a
   specification, resolve its input paths relative to the new location.
3. Measure preparation/RAM and serialization on the actual 1,000-report
   manifests. Check GPU proof compatibility and any uncovered complete-document
   path, retaining these checks separately from benchmark repetitions.
4. Inspect the frozen configurations, required pairs and exported commands
   before execution. Run through the existing sequential controller, retaining
   every attempt and its per-run verified local copy.
5. Validate all declared partners and export complete-job times, work counters
   and output checks before regenerating publication assets. Preserve failed
   or missing conditions explicitly.

The executable template and comparison contract are CPU-validated. Launch still
requires the source replay, actual-manifest preparation checks and GPU proof
compatibility above. Remaining work is tracked in root `TODO.md`.

## Conditional comparisons

All rows below retain the shared controls unless a cell explicitly changes
them. They are alternatives or additions selected for an unresolved question.
The first two rows overlap and must not be added as separate complete studies.

| Question and selection gate | Workload and configurations | Additional jobs |
|---|---|---:|
| Reconfirm the original scalar result under contemporary K controls, if that exact claim remains central | Original high 48 reports; A/B × K=3/12; p=3, width one; three blocks | 12 |
| Reconfirm the original placement-by-batching interaction, if that is the intended claim; replaces the narrower scalar confirmation | Original high 48 reports; A/B × K=3/12 × width one/four; p=3; three blocks | 24 |
| Test assignment-seed sensitivity, if generalizing across A layouts | AF01; A seeds 43/44 at K=12, p=3, width four; three timings each, using declared contemporary primary A/B controls | 6 |
| Test substantial-workload batched strong scaling, if that scaling claim is required | AF01; B, K=12, width four; p=1/2 with three timings each, sharing declared contemporary p=3 controls | 6 |
| Confirm input-shape behaviour on a larger natural workload, if the 48-report scope limits that claim | AF01; B, p=3, K=12; 2,000-token chunks at widths one/sixteen and 32,000-token scalar chunks; three randomized timing blocks with fresh controls | 9 |
| Measure fixed-corpus throughput, if an exact corpus-wide statement is required | All 17,480 current calibration-excluded sources; A/B, p=3, K=48, width four; five randomized paired blocks | 10 |

The six-job counts apply only when controls are declared in the same cohort and
scheduled to support the comparisons. Later separate campaigns require fresh
relevant controls and a revised count. The runner currently inherits one
assignment seed per campaign, so the seed extension cannot yet be expressed as
these additional conditions. Spark also chooses physical GPU destinations;
rotating hardware subsets is not an enforced control. A hardware-blocked scaling
claim requires validated allocation support, otherwise report the actual fixed
or observed subset limitation.

The full-corpus row uses a different pool from the fresh AF draws: it excludes
all 24 calibration sources but includes earlier benchmark sources. Its 17,480
count replaces the older 17,496-pool assumption for this prospective scope.
Refresh exclusions before freezing a later cohort. Actual extreme recursive
paths and host-memory feasibility are gates for that row, rather than an
automatic 175-report stress factorial before AF execution.

If the initial AF study leaves an important broader claim unresolved, use its
workload and timing variation to choose a separately frozen confirmation stage.
Its number of workloads and timing blocks is selected before execution;
additional favorable timings are not an acceptance rule.

NF4 remains optional after the FP16 operating-point question is resolved. The
[existing template](../../configs/experiments/quantization.example.toml) compares
FP16/NF4 at common widths one/two on the original high 48 reports, with B, p=3,
K=12 and three repetitions: twelve jobs if selected. It needs real loading and
padded-capacity validation. A wider NF4 operating point is a separate treatment,
with fresh controls and output checks. See the [NF4 guide](../guides/quantization.md).

Beyond the conditional natural input-shape confirmation, further shape sweeps,
C, independent chunks and small weak-scaling repeats
have no default allocation. Rolling admission and other scheduling backends
require consequential residual behavior in the completed traces. The older
142-run review program is reference material rather than the selected plan.

### Larger input-shape workloads

The completed 48-report study already contains 50 scalar chunk calls at the
32,000-token limit, or 32 physical short-input chunk batches at width sixteen,
plus scalar merges. Its within-condition timing ranges are 0.59--2.51% of the
medians. Three repetitions describe that fixed workload, without establishing
broader stability.

AF01 contains 1,000 reports. Its saved token counts imply 1,026 logical chunks
at a 32,000-token limit, but only 23 reports exceed that limit. A natural
confirmation therefore adds many calls without making every request nearly
32,000 tokens. A study of sustained long requests needs a separately declared
long-report subset and must report that selection rather than calling it a
natural sample.

More reports add admission windows; the two-report FIFO limit still bounds
the requests available inside each window. Larger N does not guarantee full
width sixteen or a larger padding fraction. Report achieved widths and padded
slots alongside source lengths. Longer runs can amortize model startup, while
preparation cost grows with the input and temporal interference can remain.
Use matched randomized blocks and report individual timings and tails rather
than assuming longer execution guarantees stability.

The nine-job confirmation uses its own 2,000-token scalar control; the primary
AF study's 2,048-token width-four condition is not a substitute. Before freezing
this separate cohort, its workload-size reporting and required output
comparisons must accept the larger manifest. Every condition must process the
same full set of reports; changes in chunk size still change generated work
and final text. At fixed p=3, report complete-job throughput and paired shape
ratios, without inventing a one-GPU scaling-efficiency baseline.

## Analysis and interpretation

Complete-job time is the primary endpoint. For a matched A/B block, retain the
paired difference and `d = log(T_A / T_B)`, where positive values favor B. Report
every workload/K/block point. Summarize each K separately; if combining workload
effects, state their weighting. A geometric mean ratio and a ratio of separate
median times estimate different quantities. Selecting each policy's fastest
observed K is descriptive tuning; superiority at a selected operating point
needs held-out confirmation.

This fixed three-repetition study reports medians and observed ranges; it
declares no confidence, practical-equivalence or efficacy-pass claim. An optional
geometric mean at a fixed K gives each fully observed workload equal weight.
Keep uncertainty at the job/workload level and state its assumptions. Repeated
documents and identical summaries do not add independent timing or quality
observations. Shared controls remain shared observations.

Retain exact source/request coverage and all failed or incomplete attempts.
Report actual batch widths and generated work beside throughput. Counts and
phase spans explain costs without being added again to complete-job wall time;
worker tails and device-wide activity remain diagnostics rather than isolated
causal contributions. Preserve valid slow runs.

Use existing per-document hashes and ROUGE-1/2/L. Identical text passes the named
relative-preservation rule; changed text remains inconclusive, and missing
partners cannot pass. ROUGE measures reference overlap. A stronger semantic
preservation claim requires separately declared source-grounded evidence;
human-review tooling is not required for a narrowly scoped runtime comparison.
Implementation work remains in root `TODO.md`.
