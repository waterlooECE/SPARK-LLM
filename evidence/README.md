# Saved experiment evidence

The [findings](../docs/findings.md) summarize the completed experiments. The
[report evidence map](../docs/report/evidence-map.md) connects those findings
to exact published assets. This directory retains measured outputs and
supporting records. Working attempts and local collected bundles also live
under the ignored `results/` directory.

## Results used in the current report

| Comparison | Saved records |
|---|---|
| Experiments 1–8 on Ecetesla | The [experiment-to-run map](../docs/experiment-runs.md) lists the shared 120 accepted jobs and their controls. Each study's checked data are linked in the [evidence map](../docs/report/evidence-map.md#distributed-experiments). Use the [result guide](../docs/guides/find-results.md) to locate the original shared archives. |
| Experiment 4 on natural draws | The [AF checkpoint](af-natural/README.md) retains the 54 accepted jobs, 63 declared output comparisons and final audit. The shared 500-report subset uses its own matched timing pairs. |
| Experiment 9 on Nebula | The [final comparison](nebula-14b-comparison-run33/README.md) retains all 99 jobs across 1.5B, 7B and 14B. The [three-model trace analysis](nebula-trace-analysis-three-models/README.md), [FLOP estimates](nebula-flop-estimates/verification.json) and [targeted source review](../docs/report/evidence-map.md#source-review-of-the-longest-15b-reports-e37) support its interpretation. |
| Report streaming | The [historical window control](nebula-streaming-baseline/reference.json) binds the fixed-window observations. The [streaming evidence entry](../docs/report/evidence-map.md#matched-15b-7b-and-14b-results-e28) locates the local verification record. |

## Earlier results and calibration

| Evidence | Scope |
|---|---|
| [Complete FP16 study](full-study/) and [scalar checkpoint](length-scaling/) | Earlier 48-report principal and natural cohorts. The scalar checkpoint overlaps the complete study. |
| [Execution-policy evidence](execution-policy/) and [1,000-report follow-up](experiment-5/README.md) | Earlier document-owned and independent-chunk comparators and their output checks. |
| [Workload scaling](workload-scaling/README.md) and [estimated compute](estimated-compute/README.md) | Earlier measured comparisons and accepted-attempt history. The [compute-cost calibration](compute-cost-calibration/README.md) records the fit and held-out inputs. |
| [Chunk-size benchmark](chunk-size-benchmark/README.md) and [input-shape benchmark](input-shape-benchmark/README.md) | Earlier complete-document measurements and acceptance decisions. |
| [Nebula 256-token cohort](nebula-input-shape/README.md) and [1.5B/7B comparison](nebula-model-comparison/README.md) | Earlier evidence used for output-cap selection or reused through matching controls. The [24-report output-cap calibration](nebula-output-budget/README.md) covers the separate budget check. |
| [Capacity and input calibration](../docs/report/evidence-map.md#earlier-evidence-and-supporting-checks) | Supporting execution and quality checks. Use the records with their original conditions and limits. |

The [combined timing review](all-study-review/README.md) links earlier
comparisons without adding another set of raw archives. The
[compact publication inputs](publication-inputs/README.md) record the original
timings, layouts and trace-derived measures used by the offline build. Earlier
records retain their recorded scope and original scientific settings.

## Reproduction and storage

Use the [saved-results guide](../docs/guides/reproduce-results.md) for figure
reproduction and optional historical reanalysis. Publication checks work from
the tracked compact measurements. New raw analysis requires the verified
original bundles, including their trace, summary, configuration and source
records. See the [bundle guide](../docs/guides/result-bundles.md#store-the-evidence)
and the [result-retention procedure](../docs/guides/result-exports.md#keep-the-results-used-by-a-publication).

Leave each saved checkpoint at its original scope. The
[study layout reference](../docs/reference/execution.md#study-identifiers-and-result-storage)
explains how to locate frozen inputs, attempts, snapshots and derived exports.
