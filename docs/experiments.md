# Experiments

The run plan has nine study groups. The names identify the studies; the numbers
organize this list. The [configuration plan](proposal/experiment-plan.md) maps
them to executable specifications and the proposal. Commands are in the
[reproduction guide](guides/reproducing-experiments.md).
The `large-shared` preset schedules Studies 1–8 once and lets them reference
the same run IDs. AF retains its separate frozen campaign. Study 9 uses one GPU and
three matched model cohorts. The [run counts](proposal/experiment-plan.md#campaign-counts) count
physical submissions rather than adding each experiment's references.
The [500-report selections](../configs/workloads/reduced-500/README.md)
support the matched controls. Studies 6 and 7 use larger nested sets, and AF
uses three 1,000-report draws.

## Experiment designs

A is equal-count placement, B is source-token balancing, and C uses estimated
compute cost. `p` is GPU count, `K` is partition count, `S` is source tokens per
chunk, and `W` is maximum chunk batch width. Use FP16, three timing repetitions
per condition, fixed generation controls and scalar ordered merges. Each
repetition processes the same complete documents. Validate capacity and actual
workload preparation before executing a new campaign.

### 1. Document-length variability and strong scaling

Task: [#74](https://github.com/waterlooECE/SPARK-LLM/issues/74).

- **Compare:** A/B runtime and scaling across the low/moderate/high profiles.
- **Documents per run:** 500 from the selected profile.
- **Change:** profile, A/B and `p=1/2/3`.
- **Keep:** `K=12`, `S=2048`, `W=1` and fixed assignments within each scaling
  series. Use each policy's own one-GPU baseline.

### 2. FP16 batching interaction

Task: [#75](https://github.com/waterlooECE/SPARK-LLM/issues/75).

- **Compare:** whether batching changes the A/B runtime difference.
- **Documents per run:** 500 from the low or high profile.
- **Change:** A/B and `W=1/4`.
- **Keep:** `p=3`, `K=12`, `S=2048` and the same reports per profile.

An optional [width-four versus width-eight pilot](proposal/experiment-plan.md#optional-width-four-versus-width-eight-pilot)
can check whether wider batching reduces complete-job time under both placement
policies before freezing a new cohort. It does not replace the planned width-one/four
comparison or change the frozen AF campaign.

### 3. Spark partition-count control

Task: [#75](https://github.com/waterlooECE/SPARK-LLM/issues/75).

- **Compare:** A/B placement at different partition counts.
- **Documents per run:** 500 from the high profile.
- **Change:** A/B and `K=3/12`.
- **Keep:** `p=3`, `S=2048`, `W=1` and the same ordered reports.

### 4. Natural-workload placement

Task: [#76](https://github.com/waterlooECE/SPARK-LLM/issues/76).

- **Compare:** A/B placement and partition count on natural selections; check
  batching separately on a uniform subset of AF01.
- **Documents per run:** AF placement keeps 1,000 from AF01, AF02 or AF03.
  The new batching check uses the same 500-report natural subset in every condition.
- **Change:** A/B and `K=3/12/48` at `W=4` on all three AF selections. The new
  batching comparison changes A/B and `W=1/4` at `K=12`.
- **Keep:** `p=3`, `S=2048` and the same ordered reports within each comparison.

The frozen AF campaign retains its 54 jobs and 63 required output pairs.
The 500-report batching comparison needs contemporary width-one/four controls;
matching settings alone does not authorize reuse across campaigns.

### 5. Document-owned versus independent chunks

Task: [#77](https://github.com/waterlooECE/SPARK-LLM/issues/77).

- **Compare:** keeping each report in one partition task versus distributing its
  chunks and regrouping their summaries for merging.
- **Documents per run:** 500 from the high profile.
- **Change:** execution policy.
- **Keep:** B, `p=3`, `K=12`, `S=2048`, `W=1` and the merge graph. Include shuffle
  and regrouping in complete-job time.

### 6. Workload size and balancing overhead

Task: [#78](https://github.com/waterlooECE/SPARK-LLM/issues/78).

- **Compare:** A/B runtime as workload size changes, including preparation and
  placement costs.
- **Documents per run:** 500, 1,000 or 1,500 from the matched nested family.
- **Change:** document count and A/B.
- **Keep:** `p=3`, `K=12`, `S=2048`, `W=1` and the construction rules.

### 7. Reduced weak scaling

Task: [#78](https://github.com/waterlooECE/SPARK-LLM/issues/78).

- **Compare:** completion time as workload and GPU resources grow together.
- **Documents per run:** 500 on one GPU, 1,000 on two, or 1,500 on three.
- **Change:** those workload/resource levels and A/B.
- **Keep:** `K=4p`, `S=2048`, `W=1` and the same nested manifests as Study 6.

### 8. Estimated-compute placement

Task: [#77](https://github.com/waterlooECE/SPARK-LLM/issues/77).

- **Compare:** C with A/B after a compatible disjoint-calibration screen.
- **Documents per run:** 500 from the high profile.
- **Change:** A/B/C.
- **Keep:** `p=3`, `K=12`, `S=2048`, `W=1` and include planning cost.

### 9. Input shape and batching

Task: [#79](https://github.com/waterlooECE/SPARK-LLM/issues/79).

- **Compare:** wider batches of short chunks with longer scalar chunks at
  matching nominal source-token totals, including their effects on generated work.
- **Documents per run:** the same 500-report natural subset of AF01 in every condition.
- **Change:** the matched settings below.
- **Keep:** B, `p=1` on Nebula, `K=12`, FP16 and the two-report FIFO window.

| 2,048-token chunk width | Scalar source-token limit at width one |
|---:|---:|
| 1 | 2,048 |
| 2 | 4,096 |
| 4 | 8,192 |
| 8 | 16,384 |
| 12 | 24,576 |
| 15 | 30,720 |

The arms share the 2,048-token width-one baseline. Each of 1.5B, 7B and 14B
has **11 configurations, 33 jobs and 45 required output pairs**. The
[completed comparison](../evidence/nebula-14b-comparison-run33/README.md) uses
the same reports and physical GPU in all three cohorts. Equal nominal source
tokens can yield different computation and summary outputs.

## Conditional comparisons

Widths above fifteen can extend the batching arm after capacity validation;
they need no scalar partner. Longer chunks at width two answer a separate
size-by-width interaction question. Neither extension is in the matched run
matrix above. The proposal's numbered items 8 and 9 describe conditional batch
waiting and worker-pull, not Studies 8 and 9 in this run list.

## Other documentation

- [Results and findings](findings.md).
- [Retained measurements and configurations](../evidence/README.md).
- [Setup, execution and collection](guides/reproducing-experiments.md).
- [Code style](guides/code-style.md) and [development workflow](guides/development.md).
