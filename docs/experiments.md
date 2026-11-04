# Experiments

The run plan has nine study groups. The names identify the studies; the numbers
organize this list. The [configuration plan](proposal/experiment-plan.md) maps
them to executable specifications and the proposal. Commands are in the
[reproduction guide](guides/reproducing-experiments.md).

## Experiments to run

The [configuration matrix](proposal/experiment-plan.md#experiment-configurations)
defines document counts, varied settings and fixed controls. Its
[campaign counts](proposal/experiment-plan.md#campaign-counts) account for shared
conditions and repetitions. The questions below identify each comparison.

### 1. Document-length variability and strong scaling

Task: [#74](https://github.com/waterlooECE/SPARK-LLM/issues/74).

Compare equal-count and token-balanced runtime and scaling across the constructed
length profiles. See [principal studies](guides/principal-campaign.md).

### 2. FP16 batching interaction

Task: [#75](https://github.com/waterlooECE/SPARK-LLM/issues/75).

Compare whether wider tensor batches change the placement runtime difference.
See [batching validation](guides/tensor-batching.md).

### 3. Spark partition-count control

Task: [#75](https://github.com/waterlooECE/SPARK-LLM/issues/75).

Compare placement policies at different Spark partition counts. See
[sensitivity comparisons](guides/sensitivity-analysis.md).

### 4. Natural-workload placement

Task: [#76](https://github.com/waterlooECE/SPARK-LLM/issues/76).

Compare placement and partition count on natural selections, with a separate
AF01 batching check. The [AF matrix](proposal/experiment-plan.md#primary-configuration-matrix)
and principal specification define their separate controls.

### 5. Document-owned versus independent chunks

Task: [#77](https://github.com/waterlooECE/SPARK-LLM/issues/77).

Compare keeping each report in one partition task with distributing its chunks
and regrouping summaries for merging. See [independent chunks](guides/independent-chunks.md)
for the matched comparison and shuffle accounting.

### 6. Workload size and balancing overhead

Task: [#78](https://github.com/waterlooECE/SPARK-LLM/issues/78).

Compare placement runtime as workload size changes, including preparation and
assignment costs. See [workload-size comparisons](guides/workload-sizes.md).

### 7. Reduced weak scaling

Task: [#78](https://github.com/waterlooECE/SPARK-LLM/issues/78).

Compare completion time as workload and GPU resources grow together. The
[combined workload-scaling procedure](guides/workload-sizes.md) uses the same
nested family as Study 6.

### 8. Estimated-compute placement

Task: [#77](https://github.com/waterlooECE/SPARK-LLM/issues/77).

Compare estimated-compute placement with equal-count and token-balanced placement
after a compatible disjoint-calibration screen. See [compute-cost evaluation](guides/compute-cost.md).

### 9. Input shape and batching

Task: [#79](https://github.com/waterlooECE/SPARK-LLM/issues/79).

Compare wider short-chunk batches with longer scalar chunks at matching nominal
source-token totals. Use the [matched ladder](proposal/experiment-plan.md#input-shape-configuration-matrix)
and [input-shape procedure](guides/input-volume.md). Retain generated work and
quality alongside runtime; nominal source volume alone does not establish equal
computation or summary quality.

## Conditional comparisons

The [input-shape plan](proposal/experiment-plan.md#input-shape-configuration-matrix)
defines the optional wider-batch and long-chunk width-two comparisons. The
proposal's numbered items 8 and 9 describe conditional batch waiting and
worker-pull, not Studies 8 and 9 in this run list.

## Other documentation

- [Experiment and report task index](../TASKS.md).
- [Results and findings](findings.md).
- [Retained measurements and configurations](../evidence/README.md).
- [Setup, execution and collection](guides/reproducing-experiments.md).
- [Code style](guides/code-style.md) and [development workflow](guides/development.md).
