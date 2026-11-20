# Experiment 9 findings compared with related work

Compared on November 17, 2026, using the unchanged [scope](scope.md) and
[experiment matrix](experiment-matrix.md). The project evidence is the
completed Qwen2.5-1.5B/7B cohorts and their saved traces: 500 ordered
GovReport reports, eleven conditions per model and three timings per condition.

The main contribution is a workload-level characterization of fixed-membership
GPU batching and application chunk size. Wider batching improves completion
time in both checkpoints, with little additional benefit from width twelve
to fifteen. Longer scalar chunks finish sooner while removing much of the
intermediate generation and merge work. The selected papers provide related
application and engine mechanisms; their different controls and clocks do
not establish a performance ranking against SPARK-LLM.

## Measured project results

Each speedup pairs a condition with its own model's 2,048×1 baseline in the
same repetition. The table shows complete-job medians separately from those
three paired ratios. Memory is peak PyTorch reserved GiB.

| Configuration | 1.5B median seconds | 7B median seconds | 1.5B paired speedup range | 7B paired speedup range | Reserved GiB, 1.5B / 7B |
|---|---:|---:|---:|---:|---:|
| 2,048×1 | 7,190.15 | 14,401.54 | 1.000× | 1.000× | 5.369 / 16.240 |
| 2,048×12 | 4,953.57 | 8,221.06 | 1.450–1.452× | 1.751–1.752× | 6.123 / 20.418 |
| 2,048×15 | 4,943.76 | 8,206.18 | 1.450–1.465× | 1.754–1.756× | 6.447 / 21.924 |
| 30,720×1 | 2,178.91 | 4,576.06 | 3.290–3.325× | 3.146–3.152× | 7.557 / 23.688 |

Values come from the retained [accepted timings](../../evidence/nebula-model-comparison/runs.csv)
and [condition summaries](../../evidence/nebula-model-comparison/conditions.csv).
The longest scalar chunk has the lowest median time among the eleven tested
conditions in both models. This is a result within two sweeps that share a
baseline; the study does not measure every chunk-size-by-width combination.

The 7B checkpoint has the stronger relative batching response but remains
slower in absolute time. At width fifteen its median job is 1.660 times the
1.5B median, and its reserved memory is 21.924 versus 6.447 GiB.
The [cross-model ratios](../../evidence/nebula-model-comparison/cross-model-ratios.csv)
are descriptive ratios of separately timed cohorts. Architecture and generated
lengths differ, so the contrast does not isolate parameter count.

## Comparison with the four selected works

| Work and source locations | Shared observation or relevant mechanism | Difference from our experiment | What our saved evidence contributes |
|---|---|---|---|
| [Parrot](../../research_review/experiment9-nebula/papers/2024-lin-parrot-osdi24.pdf#page=11), Section 8.2, Figures 11/14, PDF pp. 11–12; matrix P1/P2 | Dependent application structure matters. Its map-reduce evaluation groups independent map calls for throughput before the reducing call. Larger application chunks also reduce document latency in the shown sweeps. | Its 1.70–2.37× map-reduce ratios compare Parrot with a request-oriented vLLM baseline. Scheduling objectives, active-token capacity and client/orchestration behavior change; the setup models 200–300 ms request delays. It uses one A100/LLaMA-13B and ten academic documents, with output targets 25–100. | A width intervention within one retained execution path, two checkpoints, 500 reports and linked map/merge traces. Our 1.45×/1.75× width gains cannot be ranked against its between-system ratios. |
| [Energy Considerations](../../research_review/experiment9-nebula/papers/2025-fernandez-energy-considerations-acl.pdf#page=4), Sections 2/3.1/3.3, Figures 2/5/10/11, PDF pp. 2–5/14; matrix E1/E2 | Input length, output length, batch width and software jointly affect resource use. Backend memory management changes feasible batching. | The selected plots primarily measure energy under BF16, controlled lengths and post-warmup inference. They supply no numerical complete-job speedup for our comparison. Native PyTorch/vLLM and compilation are separate treatments from our fixed FP16/SDPA path. | Complete-job performance and reserved-memory curves for natural-EOS summarization, accompanied by actual generated work and dependent merges. The 79.1%/80.6% generation reduction in our long-chunk jobs makes output work essential to interpreting runtime. No energy saving is inferred. |
| [BatchLLM](../../research_review/experiment9-nebula/papers/2026-zheng-batchllm-mlsys.pdf#page=7), Sections 4.1–4.3.2, Figures 6/7/9/10 and Tables 1/2/4, PDF pp. 7–11; matrix B1–B5 | Offline throughput depends on prefix reuse, token supply and output-length variability. Its token-batching ablation and iteration traces provide a related explanation for underfilled work. | It combines global prefix sharing, request reordering, continuous token batching and attention changes. Sharing degree is requests per common prefix, not tensor width. Its printed 3.2× heavy-tail result is a full-engine comparison; the separate Table 4 toggle gives derived changes of +2.59%/+3.80% from rounded entries. Table 2/Table 4 GPU details and Table 1/Table 4 units remain qualified in the matrix. | Actual fixed-batch occupancy, logical EOS-inactive slots, scalar-merge timers and source-length groups for a natural summarization workload. These counters identify associations in our implementation, without predicting the gain from replacing its scheduler or engine. |
| [Multi-Request Workflows, arXiv v1](../../research_review/experiment9-nebula/papers/2026-ifath-multi-request-workflows-arxiv-v1.pdf#page=19), Sections 4–5, Figure 5, PDF pp. 18–20; matrix W1–W3 | Larger application chunks reduce workflow latency. Greater request concurrency lowers latency overall until memory feasibility constrains the tested settings. | Sequential refinement, sampled Llama-2-7B generation and dynamic request refill differ from our parallel maps and recursive scalar merges. Its A100-40GB width-32 OOM is distinct from our width-twelve-to-fifteen plateau. It uses ten long documents and ten-repeat means with 95% intervals. The inspected throughput clock is ambiguous between Section 4.3 and Listing 1. | A separately measured plateau with batch-fill and merge evidence under fixed FIFO/two-report admission. Our accepted conditions do not demonstrate a maximum feasible width or the same memory boundary. |

The engine ordering also differs between the two application papers.
Parrot's selected evaluations favor Parrot over their vLLM baseline, whereas
the inspected workflow study favors vLLM over Parrot. Their models, device
capacity, generation settings, versions and deployment paths differ.
These results do not establish a universal engine ordering or identify which
difference caused the reversal. Our cohorts contain no matched engine
replacement experiment.

## What explains our observed responses

Moving from width twelve to fifteen reduces median job time by 0.198% for
1.5B and 0.181% for 7B, while reserved memory increases. At requested width
fifteen, the observed mean is 9.36 and only 20.1% of chunk batches are full.
Scalar merges occupy 37.8%/45.5% of unique generation time. These facts are
consistent with limited benefit from increasing the requested chunk width
under the fixed admission policy. They do not isolate batch fill, merge work,
GPU saturation or another factor as the cause. Unique generation-time shares
are not measured critical-path fractions and do not establish an Amdahl bound.
The [batch records](../../evidence/nebula-trace-analysis/batch-runs.csv) preserve
each timing and counter definition.

The two models have matching chunk grouping and 8.87% input-padding slots at
width fifteen, yet different relative speedups and EOS-inactive fractions:
55.1% for 1.5B and 37.5% for 7B. Finished members remain in a tensor batch
until its longest-running member completes. This provides context for
BatchLLM's variable-ending and token-supply mechanisms. The inactive fraction
is a logical slot measure, not physical GPU idle time or a predicted percentage
runtime saving. The 7B model's larger scalar-merge share also shows why that
share alone does not explain the between-model speedup difference.

Source length provides another descriptive view. In the shortest and longest
report thirds, the median paired report-latency ratios at width fifteen are
1.444× and 1.575× for 1.5B, and 1.719× and 1.914× for 7B.
Median batch-width exposure rises from 7.00 to 12.67 in both models.
The [source-length strata](../../evidence/nebula-trace-analysis/length-strata.csv)
reuse the same 500 reports; source length, calls, generated output and batch
exposure co-vary. These overlapping worker-side report clocks exclude
initialization and cannot replace complete-job speedups.

For long scalar input, chunk/merge calls fall from 2,837/496 to 515/14 in both
models. Generated chunk and merge tokens fall from 1,181,753 to 246,834 in
1.5B and from 951,694 to 184,887 in 7B, reductions of 79.1% and 80.6%.
Reports requiring a merge fall from 494 to 14 out of 500.
The [trace analysis](../../evidence/nebula-trace-analysis/README.md) therefore
supports a changed-work interpretation of the approximately 3.3×/3.15×
speedups. Keeping the source reports and maximum output allowance constant
does not keep generated work or the summarization graph constant.

The equal-nominal-volume contrast makes this distinction concrete:
2,048×15 and 30,720×1 each allow 30,720 source tokens nominally, but their
median job times are 4,943.76 versus 2,178.91 seconds for 1.5B and 8,206.18
versus 4,576.06 seconds for 7B. Actual occupancy, attention work, call count
and intermediate generation differ. This is useful configuration evidence,
without being an equal-compute test of parallel versus scalar processing.
Application chunks also remain distinct from the engine prefill chunks used
in the serving papers.

## Contribution and limits relative to these works

The 500-report sample contains more documents than the ten-document samples
in the two selected application studies. It does not exceed the
request counts or total evaluation coverage of every paper: BatchLLM includes
6,400-request microbenchmarks and an 8,000-query industry case, while the ACL
study measures 1,024-example inference collections. Our three timings per
setting also provide fewer repetitions than the workflow study's ten.
The comparison supports a bounded coverage distinction, not an overall
claim of stronger methodology.

The project ties each shape's elapsed time to generated tokens, call counts,
actual batch fill, scalar merge work and source-length variation on matched
inputs. This is complementary evidence to the selected application-level
latency curves and engine-level prefix/token-batching results.
BatchLLM already studies several model sizes and includes mechanism ablations;
the ACL paper covers multiple platforms and software paths.
Our traces are observational and do not supply equivalent causal isolation,
hardware breadth or a new inference engine.

For these completed cohorts, the defensible conclusions are:

- Wider fixed-membership chunk batching improves complete-job time in both
  checkpoints; the 7B checkpoint has the larger relative response while
  retaining longer absolute time and greater reserved memory.
- Width twelve is near the observed plateau for this workload and uses less
  reserved memory than fifteen. This is an observed tradeoff, not a proven
  hardware limit or a change to the frozen experiment settings.
- Larger scalar chunks give the shortest measured jobs while changing the
  generated work and merge graph. The evidence does not establish an
  equal-output acceleration.
- The contribution is a reproducible application-level characterization and
  explanation of configuration tradeoffs. General performance superiority,
  novelty of batching itself and multi-GPU scaling are not established here.

Existing ROUGE measurements remain supporting output context, with the
original output-preservation verdicts retained. No new manual quality review,
factuality evaluation or quality ranking is introduced. The comparison uses
only the two completed, locally verified cohorts in the matrix and adds no 14B/32B,
historical 256-token or distributed result.

## Evidence record

The local [claim ledger](../../research_review/experiment9-nebula/comparison/claims.json)
links twelve bounded findings to matrix rows, project inputs and paper
locations. Its [source bindings](../../research_review/experiment9-nebula/comparison/source-bindings.json)
and [verification](../../research_review/experiment9-nebula/comparison/verification.json)
retain hashes, recomputed project quantities and checks against the unchanged
matrix and paper collection. Remaining publication work is recorded in root
[TODO](../../TODO.md).
