# Independent-chunk scheduling

Set `execution.scheduling_mode = "independent_chunks"` in the pipeline configuration
or an experiment condition. The default remains `document_owned`. Use the same
source manifest, chunk size, fixed merge graphs, GPU count, chunk-stage partition
count and batch treatment in comparisons.

The independent path performs two native Spark stages:

1. Source chunks are numbered in manifest/source order and assigned round-robin
   to `K` physical partitions. `chunk-layout.json` records every destination and
   source-token count. Spark chooses the GPU for each task; a document's chunks
   can execute on several workers. Each partition uses FIFO batches within the
   same configured bound on admitted document fragments.
2. Completed chunk summaries are shuffled to their document's saved merge
   partition. Before inference, each partition checks exact document membership,
   unique consecutive chunk IDs and complete coverage, then restores source
   order and runs the original recursive merge graphs at merge width one.

The document equal-count/token-balanced assignment controls merge placement in
this mode; the independent source-chunk layout uses the common round-robin rule.
It does not pretend that whole-document token balancing distributes individual
chunks. The explicit whole-chunk-stage barrier and regroup shuffle differ from
local document-owned merging. This is an execution-policy comparison, with all
synchronization, serialization, transfer and merging included in complete-job
time, rather than a claim to isolate only load balancing.

Chunk results are persisted in Spark memory/disk during the job, so collecting
stage evidence and regrouping reuse the same inference outputs. The cache is
released in `finally`. Recomputed/duplicate logical calls cannot pass trace
completeness. There is no cross-run summary cache and no automatic inference
retry. Each nonempty task must reuse the initialized host/PID/GPU/model instance
across chunk and merge stages.

`partition-results.json` retains both phases, including empty partitions, with
`phase=chunks` or `phase=merges`. Metrics report per-phase task distributions;
combined task statistics describe both stages, rather than `K` whole-document
tasks. LLM-stage timing uses tasks with actual inference work; complete-job time
also includes pass-through finalization for one-chunk documents.

Each chunk has the same logical ID as in document-owned execution. Source
readiness is recorded per document fragment. A merge worker records one
`predecessor_received` event for every chunk summary before dispatching merges.
The consumer's local receipt is a conservative availability observation after
regrouping, not the producer's original output timestamp. Producer events retain
their own clocks, task IDs and output availability; analysis retains receipts and
bounds host clocks with native Spark task launch/finish evidence. No remote
monotonic timestamps are subtracted to invent transfer/dependency latency.

The existing pipeline launcher, experiment runner, metrics and quality commands
work with this mode. Source selection and fixed merge topology remain shared.
For example, copy a development configuration, change only scheduling mode, and
submit through `scripts/submit_cluster.sh` as described in
[Spark execution](spark-execution.md). Rebuild saved metrics and quality with
`scripts/analyze_run.py`.

## Matched comparison and offline reporting

The [execution-policy specification](../../configs/experiments/execution-policy.example.toml)
declares one document-owned/independent-chunk pair at fixed token-balanced
placement. Its example uses three GPUs with 12 partitions and scalar inference.
Set the base configuration and prepared manifest paths before freezing a new
campaign through the [experiment runner](experiment-runner.md). Do not add this
comparison to a retained campaign plan or replace its source.

`kind = "execution_policy"` requires exactly one condition of each mode. All
other configuration values must match, including model and generation settings.
Both conditions use the same source manifest and whole-document assignments;
those assignments determine merge placement in the independent path. A separate
pair can test equal-count placement. Conditions in a pair belong to the same
campaign stage and are matched by repetition.

After collection, export a stopped local campaign copy to a new directory:

```bash
.venv/bin/python scripts/export_results.py \
  --campaign /local/copied/execution-campaign \
  --output results/execution-policy-analysis
```

`campaign-summary.json` contains `execution_policy_comparisons`.
`tables/execution-policy-pairs.csv` retains each accepted pair, including output
hash equality and ROUGE-L differences. Its nested cells preserve generated work
and actual batch widths, with stage evidence and physical destinations. Standard
comparison tables and figures report seconds saved and speedup, using
document-owned execution as the baseline. Positive seconds saved means the
independent path finishes sooner. Failed or missing partners never supply a
contrast, and incomplete repetitions retain their states.

Offline checks require matching merge graphs and logical call counts. They
verify both physical stages and source-chunk destinations, with ordered
regrouping into the saved merge partitions. The measured execution interval must
cover the native stage span. Native-stage evidence includes executed shuffle
ancestors, since regrouping writes can occur outside the inference tasks.
Skipped or unrecorded parent stages remain explicit. Missing shuffle counters
are unknown, rather than zero.

The chunk-to-merge stage gap includes synchronization and collection, followed
by dispatch. It is not an isolated transfer latency. Stage windows and task
counters overlap; do not add them to complete-job time. The comparison includes
the global barrier and different merge placement, so it does not isolate only
the distribution unit. Use the [offline quality command](instrumentation.md#offline-summary-comparison)
for automatic per-document ROUGE-1/2/L comparisons of these same accepted pairs.

## Verification

Tests cover exact source coverage and stable chunk layout, out-of-order summary
restoration, missing/duplicate/mixed outputs, and cross-host readiness with
arbitrarily offset producer clocks. Verify actual chunk destinations, one model
load across both stages, complete summaries, memory and offline reproduction on
an idle authorized GPU pool before measured comparisons. CPU checks validate
the comparison/reporting logic; they do not establish real GPU execution or a
three-GPU performance result.
