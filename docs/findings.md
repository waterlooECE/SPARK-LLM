# Study findings

The [report](report/report.pdf) and [presentation](presentation/presentation.pptx)
cover the completed experiments. The [evidence map](report/evidence-map.md)
links each comparison to its measured runs and the data used for publication.

Experiments 1–8 use the shared 120-run Ecetesla campaign, with the separate
54-run natural-workload campaign also informing Experiment 4. Experiment 9
compares 99 jobs across three models on one GPU. The streaming follow-up uses a
historical control and is reported separately. Shared controls appear in more
than one experiment without adding observations.

## Placement and scaling

On fixed 500-report workloads, three GPUs give **2.88–2.98× median paired
speedups** relative to the same policy's one-GPU baseline in Experiment 1.
Token balancing saves a median **3.03%** on the high-variability profile at
three GPUs and 12 partitions. It helps less on the natural workloads.

Experiment 3 shows why partition count needs its own comparison. Increasing
from three to 12 partitions saves a median 2.00% with equal-count placement.
With token balancing, all three pairs favor three partitions. On the three
1,000-report natural draws in Experiment 4, individual paired savings from
token balancing range from −0.88% to +2.04%, with 21 of 27 pairs favoring
token balancing. Increasing the partition count gives no consistent gain.

Experiment 6 increases from 500 to 1,500 reports on a fixed three-GPU
allocation. Token balancing saves a median 3.1, 3.3 and 10.0 minutes at
500, 1,000 and 1,500 reports, respectively. The full token-balanced assignment
phase takes about 41 milliseconds at 1,500 reports and is included in the job
clock. In Experiment 7, increasing the workload and GPUs together at 500 reports
per GPU gives median three-GPU weak-scaling efficiencies of **94.45% for equal
count and 99.52% for token balancing**. The two experiments share their
three-GPU, 1,500-report runs.

## Task scheduling

In Experiment 5, distributing chunks independently saves a median **15.7 seconds
(0.42%)** on the 500-report high-variability workload. Both policies execute the
same logical work and produce identical summaries. The separate chunk stage
creates a barrier before regrouping and merging. The paired jobs start hours or
days apart, which matters when interpreting a difference this small.

In Experiment 8, estimated-compute placement makes partition durations more
even than token balancing, while the median gap between the last two worker
finishes rises from 67 to 101 seconds. Their median job times are 63.03 and
63.05 minutes, respectively. The fine-grained cost estimate improves task
balance without a consistent complete-job gain.

## GPU batching and chunk size

In Experiment 2, width-four batching reduces complete-job time by **37.5–40.0%**
on the low- and high-variability profiles. The corresponding saving is
38.8–39.9% on the 500-report natural subset in Experiment 4. The chunk and
merge calls stay the same, while changing the batch width changes some final
summaries.

<a id="matched-15b-and-7b-model-cohorts"></a>

### Experiment 9 across 1.5B, 7B and 14B

[All three model cohorts](../evidence/nebula-14b-comparison-run33/README.md)
use the same 500 reports and physical GPU. Speedup compares each treatment to
the same model and repetition's 2,048-token, width-one baseline.

- **Short-chunk batching.** Width fifteen gives median paired speedups of
  1.46×, 1.75× and 1.77×, with less than 1% change in generated tokens. Going
  from width twelve to fifteen saves at most 0.55% of median job time, while
  14B's PyTorch allocator reserve rises from 36.59 to 39.26 GiB.
- **Longer scalar chunks.** At 30,720 tokens, the measured speedups are 3.30×,
  3.15× and 3.08×. All three models generate 79–83% fewer tokens as the job
  uses fewer intermediate summaries and merges.
- **Report streaming.** At width fifteen with 1.5B, streaming fits the same
  2,837 logical chunks into 192 GPU batches instead of 303. The median time
  is 86.1 minutes with streaming and 82.4 minutes with the two-report window.
  The observed ranges overlap, and the cohorts ran at different times.

The [three-model traces](../evidence/nebula-trace-analysis-three-models/README.md)
describe actual batch fill, per-report latency and scalar-merge time. The
[arithmetic estimates](../evidence/nebula-flop-estimates/verification.json)
account for the additional attention work on longer inputs.

## Summary quality

Execution checks establish output and call coverage. ROUGE-L measures reference
overlap. In Experiment 9, all 135 declared output pairs pass structural checks.
Text changes leave quality preservation inconclusive. With 1.5B, the focused
[source review](report/evidence-map.md#source-review-of-the-longest-15b-reports-e37)
finds full coverage of 16 of 42 selected findings at 8,192 tokens and 7 of 42
at 30,720. Both settings fully support 14 of 28 selected claims. The review
uses selected content from 14 long reports and one reviewer.

## Supporting and historical comparisons

These records retain the controls, timings and limits of earlier studies.
The [evidence index](../evidence/README.md) identifies the original archives
and compact analysis.

| Comparison | Where to find the results |
|---|---|
| <a id="quality-and-correctness"></a>Earlier principal and natural output checks | [Completed FP16 validation](../evidence/full-study/validation.json) and [combined quality decisions](../evidence/all-study-review/README.md). |
| <a id="combined-review-and-rerun-decision"></a>Earlier timing and rerun review | [Combined review](../evidence/all-study-review/README.md) covers 120 earlier timings, including the successful retry of a quota-interrupted run. |
| <a id="document-owned-versus-independent-chunks"></a>Earlier execution-policy comparisons | [48-report validation](../evidence/execution-policy/validation.json) and [1,000-report evidence](../evidence/experiment-5/README.md). The maintained report uses the matched 500-report comparison above. |
| <a id="workload-size-and-reduced-weak-scaling"></a>Earlier size and weak-scaling study | [16–48-report evidence](../evidence/workload-scaling/README.md) retains the earlier controls and matched retry. |
| <a id="estimated-compute-improves-task-balance-without-a-consistent-job-time-gain"></a>Earlier compute placement | [A/B/C comparison](../evidence/estimated-compute/README.md) and [cost calibration](../evidence/compute-cost-calibration/README.md). |
| <a id="chunk-size-sensitivity-and-width-two-batching"></a>Larger chunks at width two | [Chunk-size benchmark](../evidence/chunk-size-benchmark/README.md) retains the 27 accepted runs, one OOM and two deferred repetitions. |
| <a id="sixteen-short-requests-versus-one-long-request"></a>Nominal 32,000-token call comparison | [Input-shape benchmark](../evidence/input-shape-benchmark/README.md) retains nine timings and changed-output decisions. |
| <a id="output-budget-calibration-on-24-reports"></a>Output-cap choice | [24-report calibration](../evidence/nebula-output-budget/README.md) records fewer final cap hits at 1,024 tokens and the measured overlap trade-off. |
| <a id="nebula-1024-token-input-shape-follow-up"></a>First 1,024-token Nebula cohort | [Separate 1.5B checkpoint](../evidence/nebula-input-shape-1024/README.md) supplies runs reused in the completed three-model comparison. |
