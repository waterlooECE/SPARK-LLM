# Measurement definitions

For offline commands, use [instrumentation](../guides/instrumentation.md) and
[result exports](../guides/result-exports.md). These definitions apply to the
implementation that records them; historical campaigns retain their saved source.

## Timing and acceptance

`timing.json` contains the authoritative complete-job time, from configuration
loading and raw corpus preparation through written summaries, trace validation, and
writing `accepted.json`. This measurement includes model loading
and configured warmup. Startup is also reported separately. Spark shutdown,
offline analysis, and quality scoring occur after this clock stops.
New timing artifacts record `includes_configuration_loading=true` and a separate
configuration-loading span. Older saved runs started after configuration loading;
keep their original timing boundary when reproducing them.

Driver spans follow the job from preparation and partition assignment through
context startup and allocation/model initialization/warmup. Later spans cover
Spark repartition/execution, output writing and trace verification.

Preparation has separate measurements for resolving raw inputs and checking
checksums, initializing the tokenizer, and reading/canonicalizing records.
Source tokenization, remaining selection/verification work and graph planning
are also timed. Token balancing records sorting and greedy assignment durations.
These nested measurements and parallel task counters overlap and cannot be
added to obtain job wall time.

`accepted.json` means complete summarization and validated call traces.
`analysis-complete.json` additionally means native Spark logs were joined and
quality scoring succeeded. A summarization failure writes `failure.json`; a
postprocessing failure writes `analysis-failure.json`, preserving the completed
work and raw logs. Either failure returns nonzero. A missing/duplicate call,
changed dependency, retry, incomplete token coverage, or impossible timestamp
order prevents trace acceptance. Automatic retries and speculation remain
disabled; observed attempts and failures are retained.

Campaign reports rebuild metrics from raw traces and require them to match the
saved metrics. They also recheck the monotonic job interval and rescore accepted
summaries against the saved references. Altered or incomplete evidence makes the
attempt invalid; regenerate analysis after restoring the raw artifacts.

## Events and metrics

Each logical call uses `document_id/node_id`, with stable ordered predecessors
from `plans.json`. Events distinguish dependency readiness, admission to the
serial queue, dispatch to the adapter, synchronized `generate()` start/end,
decoded output availability, and final document completion. Readiness before
queue entry exposes serial admission/order delays; it is not labeled GPU queue
wait. GPU timing brackets host calls and synchronization, not individual CUDA
kernels. The separately retained generation timer excludes trace-write overhead.

Per-call records include input/prompt/payload/generated token counts, EOS and cap
flags, actual batch width, padding/inactive slots, and PyTorch peak allocated and
reserved memory. Source-token totals remain separate from intermediate-summary
and prompt input. Warmup calls have a separate scope and do not count toward
document work.

`metrics.json` reports complete-job throughput and documents per allocated
GPU-hour, chunk/merge work separately, native LLM-stage duration, task
median/maximum/ratio, worker generation intervals, sampled device activity and
memory, and final worker drain. Task statistics include empty document
partitions, whose count is explicit. Nearest-rank p95 is emitted only at 20 or
more tasks; p99 is omitted.

Native Spark task launch/finish and raw task counters are retained and joined
by stage/task-attempt ID. Spark `Executor Run Time`, deserialize time, result
serialization time and shuffle fetch-wait time use milliseconds; executor CPU
time and shuffle write time use nanoseconds. These are task counters, not a
sequential wall-time breakdown. Stage submission-to-first-launch includes
resource waiting and must not be called pure scheduler CPU time. See the
[Spark monitoring reference](https://spark.apache.org/docs/4.0.1/monitoring.html).

## Host-memory checkpoints

New runs write `host-memory.json`. Driver checkpoints cover preparation,
placement, RDD construction and collection, output writing and acceptance.
Worker traces add `host_memory_checkpoint` events around document-owned tasks
and independent chunk/merge tasks, including failures. The driver copies those
events into the memory artifact after trace collection; interrupted runs may
retain worker records only in their raw traces.

Each value is that Python process's lifetime RSS high-water mark in bytes, from
[`resource.getrusage(RUSAGE_SELF)`](https://docs.python.org/3.12/library/resource.html).
It is not current RSS or an isolated phase peak. A reused worker can retain a
peak from model initialization or an earlier task. Do not subtract checkpoints
to estimate phase memory or sum process maxima into a simultaneous peak. JVM
memory and current-RSS samples are explicitly unavailable.

Instrumentation before acceptance is included in complete-job time. The
after-acceptance checkpoint and final persistence follow the same existing clock
endpoint as `timing.json`. Older frozen campaigns keep their original source
and have no retroactively inferred host-memory measurements.

Raw monotonic timestamps are compared only on the same host. Driver task
launch/finish brackets bound each host's offset to the driver timeline, allowing
one millisecond for Spark timestamp rounding. Call timestamps are exported as
driver-time intervals with uncertainty; inconsistent bounds remain unmapped.
Wall-clock versus monotonic drift is reported. Do not infer precise cross-host
ordering inside those bounds. No-generation windows include CPU work and waits;
sampled device utilization is not per-process utilization or proof of GPU
saturation.

The observed completion report starts from the driver-observed last document
task, follows its final document's latest-available predecessor chain, and shows
admission, queue, preparation, execution and output delays. Prior GPU-call links
and observed GPU occupancy during ready-to-dispatch waits expose resource/order
delays alongside dependencies. These traces describe the measured execution;
they do not prove a counterfactual schedule or infer causality from the longest
logical chain alone.

## Reference-overlap scores

ROUGE-L uses locked `rouge-score==0.1.2`, Porter stemming, per-document precision,
recall and F1, and document-macro means. Metric and NLTK versions plus summary
and reference hashes are recorded. This is `rougeL`, not sentence-union
`rougeLsum`; see the [metric implementation](https://github.com/google-research/google-research/tree/master/rouge).
Before scoring, saved source/reference checksums must match the input manifest,
and final-summary hashes must match the acceptance record.

The separate offline validator adds ROUGE-1 and ROUGE-2 while retaining
revalidated ROUGE-L. All three report per-document precision, recall and F1 with
Porter stemming and document-macro means. Identical source/reference/summary
triples reuse the additional scores; paired reports retain per-document
differences. These overlap scores do not establish factual accuracy or a
quality-preservation threshold.

Evaluation uses ROUGE-L with automatic completeness and provenance checks.
These checks do not establish factual accuracy or coherence. Human review is
outside the agreed scope. Existing runs may contain `review-selection.json`
and `human_review_status="pending"`; these fields do not gate acceptance.
The optional review exporter remains available in code but is not required for
evaluation. Retain saved artifacts unchanged.

The separate [LongDocFACTScore feasibility pilot](../guides/longdoc-factscore.md)
can score saved reports and final summaries locally. It records model-estimated
source consistency, scoring coverage, failures and token truncation. It is
optional post-hoc analysis and does not change campaign acceptance or establish
verified factual accuracy.

## Output preservation

Identical text passes relative output preservation; changed text stays
inconclusive. Missing or incompatible required partners fail the check.
These decisions do not establish factual accuracy. Analysis completion alone does
not mean that a preservation requirement passed.

Use the [offline summary comparison](../guides/instrumentation.md#offline-summary-comparison)
to apply the declared requirements. The [exit-status reference](study-cli.md#quality-and-exit-decisions)
distinguishes workflow outcomes from individual validator and Make statuses.

## Export fields and figures

`tables/` contains CSV observations and summaries plus LaTeX fragments:

Condition and run tables identify the workload and its controls: `p`, `K` and
chunk width/size. They report accepted/planned repetitions with time, throughput,
work and ROUGE-L. Run rows retain the existing human-review status field for
compatibility; it is not an acceptance requirement. A separate attempt table
records failures, exclusions and controller status.

Worker and stage tables report memory and generated work. Phase, chunk-batch and
dependency tables add planning costs, physical batch occupancy and observed
delays. Chunk-batch counts exclude scalar merges. Nested phases and dependency
rows can overlap, so they cannot be summed into complete-job wall time. Stage
generation seconds are distinct from complete-job throughput.

`tables/work-aware.csv` puts each planned run's throughput beside its generated
work and actual chunk batch width. It also reports full batches, padding and
inactive EOS slots. Missing or invalid runs keep their state and have blank
performance values. `plot-data.json` retains these observations and condition
statistics; an unavailable denominator has no numeric observation.

`metric-definitions.json` defines the denominators. Generated tokens/s uses the
complete-job wall time and counts intermediate chunk and merge outputs. The
per-allocated-GPU rate divides that work by GPU count and complete-job time.
Chunk generation rates instead divide by summed generation intervals across
workers. These intervals can overlap across hosts, so their sum is not job
wall time. Generated-token throughput measures executed work, not summary quality.

Memory columns keep PyTorch allocated and reserved peaks separate from sampled
whole-device memory. Polling can miss a peak, and per-worker maxima need not occur
together. Worker completion tails describe when tasks finish; they do not measure
physical GPU idleness. Larger source chunks change the processing graph and
output allowance, so their timing ratios describe pipeline configuration tradeoffs.

Comparison tables use the matched A/B/C and strong/weak scaling reports, as well
as batching, partition-count and workload-size studies. Chunk-size and NF4
weight-format reports are also included. Each observation identifies its
repetition and contributing run IDs. A missing baseline leaves its comparison
without a denominator.

`tables/policy-pairs.csv` lists every planned same-K A/B repetition, including
unavailable partners and their states. Accepted pairs report `T_A - T_B` and
`ln(T_A / T_B)` alongside the existing ratio. Both are positive when B finishes
sooner. Each row identifies the workload manifest and K. Original driver start
timestamps give the A/B start gap; this gap includes the earlier job's execution
and is not idle time. An unavailable timestamp stays blank.

The comparison tables and `campaign-summary.json` summarize each workload/K
group separately, using medians and observed ranges. A completed A/B pair can
be reported while its cross-K partners are missing; the four-cell K contrast
still requires all its partners. A partial campaign remains incomplete. These
descriptive summaries make no confidence or efficacy-pass claim. Output-hash
differences remain separate from timing effects and do not establish quality
preservation.

When a campaign has a frozen analysis protocol, `analysis-plan.json` preserves
its exact bytes in the export. Its source path and checksum remain in provenance.

Declared [execution-policy comparisons](../guides/independent-chunks.md) add matched
document-owned/independent-chunk observations in
`tables/execution-policy-pairs.csv`, including stage and shuffle counters.

CSV keeps numeric precision. LaTeX rounds display values and escapes special
characters. Both condition and comparison tables label campaign purpose and
incompleteness. Missing numeric data is blank in CSV and `NA` in LaTeX, with n=0.
The [report build](../report/how-to.md) attaches complete benchmark exports by
label, checks their file hashes and snapshots tables/figures under relative
paths. It includes the conditions table; select additional figures and comparisons
when writing the results. Development and incomplete exports remain useful for
diagnostics but cannot be attached through the whole-campaign build option.
The report also uses separately audited scalar and complete-study records;
their scope and quality decisions are described in the report guide. This does not relax
whole-campaign export acceptance.

`figures/` contains standalone vector PDF and PNG versions of each plotted view:

- Complete-job time and useful throughput for each input manifest, with individual
  repetitions, medians, observed ranges and accepted/planned counts.
- A work-aware companion view of source throughput beside generated tokens,
  mean actual chunk width and padding. It preserves individual repetitions and
  unavailable conditions rather than assuming equal work or full batches.
- Length-variability curves only when matched selection metadata, fixed controls,
  source composition and token-volume tolerance identify an unambiguous family.
  Different source documents and generated work still limit causal interpretation.
- Matched contrasts with each policy's own baseline. Unavailable levels remain
  gaps; no chart is produced when a comparison has no matched observations.
- GPU generation timelines and terminal dependency delays for a representative
  run. Selection uses the run nearest the condition's median accepted job time,
  with ties resolved by repetition and then run ID. Intervals show conservative
  driver clock-alignment bounds; inconsistent mappings are omitted.

Native Spark task timestamps remain in `plot-data.json`. Per-call delays can
overlap and cannot be added into a job-time breakdown. A generation gap can
include initialization or another process's work, so it does not by itself
establish physical GPU idleness.

Calibration/development figures visibly say they are not benchmarks. Ranges are
min/max observations, not confidence intervals. Full raw values remain in CSV and
`plot-data.json`. No trend is inferred between untested levels. The figures use
fixed styles, bundled DejaVu fonts and deterministic jitter without TeX or a GUI.

`campaign-summary.json` retains freshly rebuilt analysis. `provenance.json`
records input/output hashes, environment, figure names and representative run
selection. The exported `source/` and lockfile preserve the analysis implementation,
which may be newer than the campaign's original run code. Existing campaign report
files and Python caches are excluded from the input hash inventory because the
exporter does not use them as evidence.

## Calibration cost estimates

A condition receives an estimate only from complete-job pilots with the exact
same input manifest, resolved controls, package source and lockfile hashes.
Changing corpus size, `p`, `K`, policy, batching, scheduling, startup/cache policy
or implementation leaves it uncovered. No single-chunk extrapolation or
assumed scaling factor fills the gap. Obtain a representative complete-job pilot
for each uncovered condition before treating its cost as known.

Per-condition estimates include observed median/range and sample count, planned
run count, complete-job seconds and `sum(p*T)/3600` GPU-hours. Initialization and
warmup are already in `T` and are not added twice. For runner attempts, the
recorded launcher time also supports an explicit submission/shutdown/analysis
allowance. The declared reserve fraction applies to nominal reservation time;
it is a planning allowance, not measured GPU busy time or a promise that it
covers all failures. When launcher overhead was not recorded, reservation cost
stays unknown.

Totals describe the complete frozen run list, not only remaining runs. Missing
pilots are listed, the known partial total is labeled, and `budget_complete`
stays false. These totals do not silently include extra calibration/capacity
work or unplanned confirmation repeats. Budget those separately.
Capacity coverage is independent of timing coverage and checks compatible
model/backend/tokenizer-related settings, output/context limits and source.

Freeze scientific settings only after reviewing workload supply, occupancy,
capacity on required GPUs, complete-job cost/variation and quality. The report
supplies evidence without declaring the full experiment campaign ready or
turning development pilots into performance conclusions.

## Sensitivity contrasts

For matched batching cells, define the token-balancing benefit as `T(A)-T(B)`.
The batching interaction is:

```text
[T(A, higher width)-T(B, higher width)] - [T(A, width 1)-T(B, width 1)]
```

Positive change means more seconds saved by token balancing at the higher width.
This is an absolute-time contrast, not a significance test or unchanged relative
speedup. Actual chunk occupancy excludes scalar merge calls and must account for
every chunk slot.

Partition-count sensitivity reports each policy's complete-job seconds saved by
the larger K and the change in token-balancing benefit. Job time already includes
placement and scheduling costs; no overhead is subtracted again. The four-cell
contrast needs all four accepted partners. Same-K A/B pairs can be reported
separately while cross-K partners remain missing.

## Supplemental ROUGE uncertainty

The default is 10,000 paired source resamples with seed 852503 and 95% percentile
intervals, using NumPy's [linear quantiles](https://numpy.org/doc/2.1/reference/generated/numpy.quantile.html).
Treatment differences remain paired, following the
[paired resampling principle](https://docs.scipy.org/doc/scipy/reference/generated/scipy.stats.bootstrap.html).
Available repetition differences are averaged within each unique source before
resampling. Repeated identical outputs and duplicate source appearances do not
increase the source-unit count. Directed condition pairs and workload/K contexts
remain separate. Missing partners make their groups partial or unavailable.

These are supplemental source-sample intervals for reference overlap. They are
not job-time uncertainty, factual accuracy or semantic-equivalence tests. They
do not replace the frozen descriptive analysis protocol. The saved design
records the supplemental timing, seed, method and NumPy version; its source
snapshot supports reproduction without rerunning inference.
