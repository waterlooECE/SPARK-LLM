# Run instrumentation and quality checks

The pipeline writes JSONL events and native Spark event logs during execution.
Its outputs include final summaries and completeness evidence, with timing and
ROUGE-L measurements. [Tensor batching](tensor-batching.md) adds shared physical
batch IDs and actual widths, plus padding and EOS-inactive-slot counts. Merges
use width one.

## Configure and run

On the configured driver, install CPU-side data and evaluation dependencies:

```bash
uv sync --frozen --extra data --extra evaluation
./scripts/submit_cluster.sh --config configs/local-two-gpu.toml \
  scripts/run_pipeline.py \
  --manifest /absolute/path/to/workload.json \
  --output /absolute/shared/path/to/results/new-run
```

The output must be a new, absolute directory on the shared home filesystem.
Allocation probes verify driver-to-worker reads and worker-to-driver writes
before loading models. Workers append separate host/PID trace files. Each event
is flushed, so an interrupted call retains its preceding events. This is not an
`fsync` durability guarantee against a filesystem or host failure.

`instrumentation.gpu_sample_interval_seconds` sets the device-wide
`nvidia-smi` sampling interval (default one second). Sampling starts before model
loading in a separate process and continues after Spark retires an idle Python
worker. Events record the sampler PID and the model worker's `owner_pid`.

The driver refreshes a shared control file every five seconds. If it stops
changing for two minutes, the sampler expires without a successful stop
acknowledgement. At normal completion, the driver writes a stop value to the
existing control file to avoid NFS missing-entry caching, then checks each
sampler's flushed acknowledgement before accepting the run. Sampling errors
remain in the trace.

Each `nvidia-smi` subprocess has a five-second timeout. Spark shutdown is
attempted even if sampler cleanup fails, and cleanup errors are attached to the
existing failure without replacing it.

## Timing and acceptance

`timing.json` contains the authoritative complete-job time, from configuration
loading and raw corpus preparation through written summaries, trace validation, and
writing `accepted.json`. This development measurement includes model loading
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

## Reproduce metrics and quality scores

All selected reports and references are retained in `corpus.json`. The actual
imported Python package, lockfile, packaging metadata and analysis launcher are
copied to `source/`, with SHA-256 hashes in `source-hashes.json`. Regeneration
uses saved artifacts and does not reload the model or fetch the dataset. It
rewrites the run's derived analysis files, so use a disposable working copy,
outside retained evidence, with the matching saved analysis source:

```bash
run=/absolute/path/to/working-copy/run
PYTHONPATH="$run/source/src" .venv/bin/python \
  "$run/source/scripts/analyze_run.py" "$run"
```

Runs can be copied to another machine; analysis resolves traces relative to the
copied run directory. The same command on a failed run writes
`failure-metrics.json`, retaining completed-call costs, known token counts and
native failed/retried task costs without reporting accepted-document throughput.
Interrupted output counts remain unknown. Failures before Spark produces a
closed event log retain `failure.json` and raw events for inspection.

ROUGE-L uses locked `rouge-score==0.1.2`, Porter stemming, per-document precision,
recall and F1, and document-macro means. Metric and NLTK versions plus summary
and reference hashes are recorded. This is `rougeL`, not sentence-union
`rougeLsum`; see the [metric implementation](https://github.com/google-research/google-research/tree/master/rouge).
Before scoring, saved source/reference checksums must match the input manifest,
and final-summary hashes must match the acceptance record.

Evaluation uses ROUGE-L with automatic completeness and provenance checks.
These checks do not establish factual accuracy or coherence. Human review is
outside the agreed scope. Existing runs may contain `review-selection.json`
and `human_review_status="pending"`; these fields do not gate acceptance.
The optional review exporter remains available in code but is not required for
evaluation. Retain saved artifacts unchanged.

## Offline summary comparison

Use a stopped, verified local campaign copy after result collection. This command
revalidates successful attempts using the existing trace and artifact checks,
then writes additional ROUGE-1/2 measurements alongside the retained ROUGE-L:

```bash
make quality CAMPAIGN_DIR=results/full-study-reproduction/evidence/principal \
  OUTPUT=results/principal-quality
```

The example input is the checkpoint restored through the
[saved evidence guide](../../evidence/README.md). For another study, use its
collected campaign directory. The output must be new and outside the input
campaign. The command does not load a model, contact servers or modify input
files. It rejects active controllers and held runner locks, and checks that
input hashes remain unchanged before publishing its outputs.

`quality-report.json` contains per-document scores and run means, with output
hashes and matched differences. `documents.csv` supplies full-precision values
for further analysis. `quality-report.md` summarizes output changes and paired
mean F1 differences. The output also retains evaluator source and checksums in
`provenance.json`. Original `quality.json` and acceptance records stay unchanged.

To reproduce those measurements in the same pinned CPU environment:

```bash
quality=results/principal-quality
PYTHONPATH="$quality/source/src" .venv/bin/python \
  "$quality/source/scripts/validate_summaries.py" \
  --campaign results/full-study-reproduction/evidence/principal \
  --output results/principal-quality-reproduced
```

Declared execution-policy pairs are compared automatically, as are matched
placement and strong-scaling pairs. To add a batching or optional extension pair from a
frozen comparison, use the run IDs from its plan:

```bash
.venv/bin/python scripts/validate_summaries.py \
  --campaign results/full-study-reproduction/evidence/principal \
  --output results/selected-quality-comparison \
  --compare BASELINE_RUN_ID CANDIDATE_RUN_ID
```

Repeat any explicit `--compare` pairs when reproducing that assessment.

Pairs must have the same repetition and identical document/source/reference
content. Failed, excluded and pending runs remain explicitly unscored; requesting
one in a comparison is an error. A partial campaign copy can supply completed
pairs, but the report retains its incomplete status. Altered accepted evidence
prevents publication.

All metrics use Porter stemming and document-macro means. ROUGE-L keeps its
existing `rougeL` definition. Identical source/reference/summary combinations
reuse the additional scores. Paired reports retain document differences and
generated-work counters, including EOS and cap hits. They do not assign a quality
pass threshold or treat repeated identical outputs as independent quality
evidence. Factual consistency remains unassessed.

### Check required output preservation

Reporting exits successfully when analysis finishes, even for a partial campaign
or changed text. To check a specific requirement, save a JSON file outside the
campaign that names every required pair. This example checks one three-GPU
placement pair from the retained first repetition:

```json
{
  "format_version": 1,
  "name": "high-r1-output-preservation",
  "campaign_id": "fc9c2feb908d5e168fa8",
  "policy": "identical_summary_text",
  "comparisons": [["r001-high-a-p3-b1", "r001-high-b-p3-b1"]]
}
```

Save it as `results/required-pairs.json`, then run:

```bash
make quality CAMPAIGN_DIR=results/full-study-reproduction/evidence/principal \
  OUTPUT=results/principal-pair-check REQUIREMENTS=results/required-pairs.json
```

The check revalidates the required runs and their frozen comparison controls.
Placement pairs may change placement policy; scaling pairs may change worker
count. Other declared treatments reuse their existing comparison validator.
Document membership and source/reference content must match within each pair.

`quality-report.json` adds an `acceptance` record with separate structural and
relative-output decisions, coverage and reasons. A pair passes when its evidence
is complete and compatible and every summary is identical. Changed text remains
inconclusive even when ROUGE scores match. Missing or incompatible required
partners fail the check; this is not evidence of a measured quality decline.

The direct Python command returns 0 for a passed check, 1 for unsatisfied or invalid
evidence, and 3 for an inconclusive check. Argument errors return 2. Make propagates
failure as a nonzero status; use the JSON decision to distinguish outcomes.
Unsafe or invalid input prevents report publication and produces a JSON error on
standard output. Reporting without `REQUIREMENTS` keeps its existing behavior.

The output retains the exact `requirements.json` bytes and their checksum.
When reproducing this check with its saved evaluator, add
`--requirements "$quality/requirements.json"` to the reproduction command above.
Select the required scope explicitly; a passing subset does not establish campaign
completion. This policy establishes relative text preservation, without a ROUGE
regression margin or a factual-accuracy claim.

### Declared checks for the frozen FP16 study

The study's required pairs are saved under
`configs/quality/study-fp16-20261031/`. They come from the frozen principal and
natural plans, including all three planned repetitions. Selection does not depend
on which attempts have succeeded. Their [provenance record](../../configs/quality/study-fp16-20261031/provenance.json)
retains the plan hashes and checksums of the declarations.

| Check | Required pairs | Planned runs covered |
|---|---:|---:|
| [Length variability and scaling](../../configs/quality/study-fp16-20261031/principal-length-scaling.json) | 63 | 54 |
| [Partition-count control](../../configs/quality/study-fp16-20261031/principal-partition-control.json) | 12 | 12 |
| [Batching interaction](../../configs/quality/study-fp16-20261031/principal-batching.json) | 24 | 24 |
| [Complete principal study](../../configs/quality/study-fp16-20261031/principal-all.json) | 90 | 72 |
| [Natural workload](../../configs/quality/study-fp16-20261031/natural.json) | 12 | 12 |

Length/scaling checks compare A with B at every scalar setting, and each policy's
one-GPU baseline with its two/three-GPU runs. Sensitivity checks compare A/B at
both declared levels and each policy across those levels. Directions follow the
existing reports: width one to four for batching and `K=3` to `K=12` for partition
count. The natural check covers A/B at each width and the width change within
each policy. It adds no scaling conditions.

Controls are shared between stage checks. The combined principal check removes
duplicate pairs, while retaining all 72 planned run IDs. These counts describe
offline comparisons and add no inference jobs. The declarations do not change
the frozen experiment plans or introduce quality thresholds.

To check a stopped principal copy, use:

```bash
make quality CAMPAIGN_DIR=results/full-study-reproduction/evidence/principal \
  OUTPUT=results/principal-full-quality \
  REQUIREMENTS=configs/quality/study-fp16-20261031/principal-all.json
```

The restored principal checkpoint contains all 72 planned runs. Its full-study
check returns exit code 3 because some batching comparisons change text without
a declared quality margin. Use a stage file to assess that stage and its shared
controls. For natural evidence, use the stopped natural campaign copy with
`natural.json`. Each output directory must be new. A file bound to another
campaign ID is rejected.

## Verification

```bash
make setup
make test
```

Trace tests check complete graph/token accounting and reject missing, duplicate
or altered events, unexpected retries and impossible local times. Failure records
and shared-path verification are also covered.

Analysis tests check native Spark joins and interval unions, percentile
thresholds and deterministic regeneration. Quality tests cover ROUGE
identity/disjoint cases and blinded mixed-run exports. GPU validation uses the
same pipeline command and checks both acceptance markers, per-GPU samples,
native task joins and model reuse.
