# Publication evidence map

Use this map with the [report](report.tex) and the
[PowerPoint](../presentation/presentation.pptx). The [findings](../findings.md)
explain the comparisons. The [presentation evidence register](../presentation/data/evidence-register.json)
identifies the saved inputs and run IDs behind each editable chart. The
[build guide](how-to.md) explains how to reproduce the displayed figures from
the compact records.

## Distributed experiments

The [experiment-to-run map](../experiment-runs.md) identifies the distinct
accepted runs in the shared Ecetesla campaign and where they serve as common
controls. Each compact study file binds the paired data to its accepted
archive and plan.

| Experiment | Checked data | Comparison |
|---|---|---|
| 1, placement and strong scaling (E29) | [Study 1 data](data/study-1-ecetesla.json) | Fifty-four timings. For scaling, each repetition uses its own same-policy, same-profile one-GPU baseline. |
| 2, placement and batching (E30) | [Study 2 data](data/study-2-ecetesla.json) | Twenty-four timings, including 12 scalar controls from Experiment 1. Width-one and width-four pairs hold workload and placement fixed. Physical batches and logical requests are counted separately. |
| 3, partition count (E31) | [Study 3 data](data/study-3-ecetesla.json) | Twelve timings. Six at 12 partitions also support Experiments 1 and 2. Each policy uses its own three-partition baseline. |
| 4, natural workloads (E20–E21 and E32) | [Three 1,000-report draws](../../evidence/af-natural/README.md), [500-report subset](data/study-4-ecetesla.json) | Fifty-four width-four jobs cover placement and partition count. The separate 12-job series uses the same 500-report subset at both widths. The natural draws overlap. |
| 5, independent chunks (E33) | [Study 5 data](data/study-5-ecetesla.json) | Three 500-report pairs keep source chunks, merge placement and text fixed. The regrouping counters describe the Spark stages. |
| 6, workload size and balancing cost (E34) | [Study 6 data](data/study-6-ecetesla.json), [team figure data](data/study-6-time-saved.json) | Eighteen jobs on three GPUs. The paired time savings include preparation and assignment costs. |
| 7, weak scaling (E35) | [Study 7 data](data/study-7-ecetesla.json) | Eighteen jobs at 500 reports per GPU. The six three-GPU jobs also support Experiment 6. Weak efficiency divides the one-GPU time by the matching job time. |
| 8, estimated-compute placement (E36) | [Study 8 data](data/study-8-ecetesla.json) | Nine A/B/C timings, with six controls reused from the earlier comparisons. The calibrated proxy is assessed separately from job time. |

## Matched 1.5B, 7B and 14B results (E28)

The [completed comparison](../../evidence/nebula-14b-comparison-run33/README.md)
records 99 jobs on the same ordered reports and physical GPU. Its compact data
and manifest bind the 33 accepted 14B runs to the final audit and earlier 1.5B
and 7B cohorts. The [shared chart data](data/nebula_14b_data.json) supply P01–P07,
including medians, observed ranges and the matched endpoint table.

The [three-model trace analysis](../../evidence/nebula-trace-analysis-three-models/README.md)
supplies T01–T11. It describes report latency and work by source length, actual
batch fill, and chunk and scalar-merge generation times. Report intervals
can overlap. The [FLOP data](data/nebula_flop_data.json) supply P08–P11.
The [method and verification record](../../evidence/nebula-flop-estimates/verification.json)
explain the arithmetic estimate and its generation-time denominator.

For the separate streaming follow-up, the
[fixed-window control](../../evidence/nebula-streaming-baseline/reference.json)
retains its timing and configuration binding. The locally verified follow-up
is retained under `results/analysis/nebula-document-streaming-20261123T015500843585Z/`.
Its `verified-outcome.json` records the accepted timings and original output
checks. The complete-job comparison uses earlier window runs as controls.

<a id="experiment-9-related-work-interpretation-of-e26-and-e27"></a>

## Experiment 9 related work

The report and deck use four comparisons. Each paper isolates a different
part of the application.

| Study and source location | Link to Experiment 9 |
|---|---|
| [Lin et al., Parrot](https://www.usenix.org/conference/osdi24/presentation/lin-chaofan), §8.2 and Fig. 14 | Schedules parallel chunk requests as a group before the dependent merge. Its latency is per document. We time the complete Spark job with a fixed engine. |
| [Dündar et al., Performance Analysis of Text Chunking Methods](https://doi.org/10.1109/UBMK67458.2025.11206896), §§III–IV and Table I | Compares segmentation methods on GovReport and Bill Summary US and concatenates the partial summaries. We vary the limit of nonoverlapping chunks and measure the work of ordered model-based merges. |
| [Guldogan et al., Multi-Bin Batching](https://doi.org/10.1145/3843225), §7 and Fig. 8 | Groups fixed batches by predicted output length and compares with request-order and continuous batching. We keep request order fixed and observe batch fill and inactive slots after requests finish. |
| [Recasens et al., Mind the Memory Gap](https://doi.org/10.1109/CLOUD67622.2025.00036), §§IV–V and Figs. 2 and 7 | Uses H100/vLLM profiling to identify memory-bandwidth limits during large-batch decoding. We observe little throughput gain at wider settings alongside higher reserved memory. Our experiment did not measure bandwidth. |

The [bibliography](references.bib) gives the publication details. The earlier
[paper-screening records](../../research/experiment9-nebula/experiment-matrix.md)
retain their original scope.

## Earlier evidence and supporting checks

| Record | Source and use |
|---|---|
| Input and capacity calibration | [Short-chunk batch capacity](../../evidence/short-chunk-batch-capacity/README.md), [padded chunk-size checks](../../evidence/chunk-size-padding-capacity/README.md) and [input-volume calibration](../../evidence/input-volume-calibration/README.md) retain the tested configurations and records. |
| Earlier principal, execution-policy and size results | The [129-run register](data/run_register.csv) gives original timing and configuration members. [Claim sources](data/claim_sources.json) and the [evidence index](../../evidence/README.md) retain their earlier scopes. |
| <a id="nebula-input-shape-e22"></a>First Nebula benchmark (E22) | [256-token cohort](../../evidence/nebula-input-shape/README.md), including its [source-checked examples](../../evidence/nebula-input-shape/quality-review/README.md). |
| <a id="nebula-output-budget-e23"></a>Output cap (E23) | [Disjoint 24-report calibration](../../evidence/nebula-output-budget/README.md) explains the 1,024-token cap used in the matched benchmark and its effects on stopping behavior. |
| <a id="nebula-1024-token-follow-up-e24"></a>First 1,024-token cohort (E24) | [1.5B checkpoint](../../evidence/nebula-input-shape-1024/README.md) supplies 33 timings reused in the matched comparison. |
| <a id="automated-nebula-quality-pilot-e25"></a>Automated source-consistency pilot (E25) | [24-report evaluation](../../evidence/nebula-quality-metric-1024/README.md) retains automated scores and reviewer limitations. |
| <a id="matched-nebula-model-cohorts-e26"></a>Earlier 1.5B/7B comparison (E26) | [66-run record](../../evidence/nebula-model-comparison/README.md) retains reference controls, original clock components and output comparisons reused by E28. |

Use [offline figure reproduction](../guides/reproduce-results.md) to recreate
publication assets. Use original raw bundles and their checksum companions for
fresh trace validation or rescoring.
