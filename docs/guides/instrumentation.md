# Run instrumentation and quality checks

The document pipeline writes flushed JSONL events while work runs, native Spark
event logs, final summaries, completeness evidence, timing, and ROUGE-L. [Tensor batching](tensor-batching.md) records shared physical batch IDs, actual
widths, padding and EOS-inactive slots; merges retain width one.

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

`instrumentation.gpu_sample_interval_seconds` controls a device-wide
`nvidia-smi` sampler (default one second). It starts before model loading and
continues after Spark retires an idle Python worker. Sampling runs in a separate
process; events retain its PID and the model worker's `owner_pid`. The driver refreshes
a shared control file every five seconds. A sampler expires without a successful
stop acknowledgement if that heartbeat stops changing for two minutes.
The driver writes a
stop value to an existing control file (avoiding NFS missing-entry caching) and checks each sampler's flushed acknowledgement before accepting
the run. Sampling errors remain in the trace.
Each `nvidia-smi` subprocess has a five-second timeout. Spark shutdown is attempted
even if sampler cleanup fails. Cleanup errors are attached to an existing
failure without replacing it.

## Timing and acceptance

`timing.json` contains the authoritative complete-job time, from configuration
loading and raw corpus preparation through written summaries, trace validation, and
writing `accepted.json`. This development measurement includes model loading
and configured warmup. Startup is also reported separately. Spark shutdown,
offline analysis, and quality scoring occur after this clock stops.
New timing artifacts record `includes_configuration_loading=true` and a separate
configuration-loading span. Older saved runs started after configuration loading;
keep their original timing boundary when reproducing them.

Top-level driver spans cover preparation, assignment, context startup,
allocation/model initialization/warmup, Spark repartition/execution, output
writing, and trace verification. Preparation separately measures raw resolution
and checksums, tokenizer initialization, raw reading/canonicalization, source
tokenization, remaining selection/verification work, and graph planning. Token
balancing records sort and greedy assignment durations. Nested durations and
parallel task counters must not be added to the job wall time.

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

## Reproduce metrics and review summaries

All selected reports and references are retained in `corpus.json`. The actual
imported Python package, lockfile, packaging metadata and analysis launcher are
copied to `source/`, with SHA-256 hashes in `source-hashes.json`. Regeneration
uses saved artifacts and does not reload the model or fetch the dataset:

```bash
.venv/bin/python scripts/analyze_run.py /absolute/path/to/run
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

Before inference, `review-selection.json` freezes a seeded sample of document
IDs (`quality.review_sample_size`, default five, or all documents if fewer).
Combine comparison runs into one shuffled blinded reviewer artifact:

```bash
.venv/bin/python scripts/analyze_run.py /absolute/path/to/run-A \
  /absolute/path/to/run-B --review-output /absolute/path/to/new-review
```

Give reviewers only `reviewer.json`. Keep `answer-key.json` separately; it maps
opaque case IDs to runs/documents. The reviewer sees report/reference/summary,
the pinned `support-coverage-coherence-v1` rubric, and blank ratings from 0 to 2 for
factual support, coverage and coherence. Conditions, run paths, IDs and timings
are absent from that artifact. Human review remains pending until people fill
the forms; no ratings are generated by the pipeline.

## Verification

```bash
uv sync --frozen --extra data --extra evaluation
.venv/bin/python -m unittest discover -s tests/unit -v
```

Tests cover complete graph/token accounting, missing/duplicate/altered events,
failure retention, retries and impossible local times, shared-path verification,
native Spark joins, interval unions, percentile thresholds, deterministic
regeneration, ROUGE identity/disjoint cases, and blinded mixed-run exports.
Validate the same pipeline command on the available shared GPUs and inspect both
acceptance markers, per-GPU samples, native task joins and model reuse evidence.
