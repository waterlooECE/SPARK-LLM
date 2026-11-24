# Experiment 9 conclusions

The original conclusions cover the completed Qwen2.5-1.5B/7B cohorts on the same
Nebula GPU: 500 ordered GovReport reports, eleven conditions per model and
three timings per condition. They follow the checked
[findings comparison](comparison.md) and [experiment matrix](experiment-matrix.md),
dated November 17, 2026.

## Conclusion text

Wider fixed-membership chunk batching improved complete-job performance in
both checkpoints. At a 2,048-token source-chunk limit, requested width fifteen
achieved paired speedups of 1.450–1.465× for 1.5B and 1.754–1.756× for 7B
against each model's same-repetition width-one baseline. These gains include
the surrounding application work within the complete-job clock, rather than
measuring decoding alone. The
[accepted timings](../../evidence/nebula-model-comparison/runs.csv) retain all
three observations for each configuration.

Width twelve was near the observed performance plateau under the fixed
FIFO and two-report admission policy. Increasing the requested width from
twelve to fifteen reduced median job time by 0.198% for 1.5B and 0.181% for
7B. Peak reserved memory increased from 6.123 to 6.447 GiB and from 20.418
to 21.924 GiB, respectively. Width twelve therefore represents an observed
time–memory tradeoff for this workload; the measurements do not establish
a universal optimum or a hardware saturation point.

The 7B checkpoint benefited more in relative terms from wider batching,
while retaining longer absolute execution time and higher reserved memory.
At width fifteen, its median job took 8,206.18 seconds compared with
4,943.76 seconds for 1.5B, a descriptive ratio of 1.660. This is a checkpoint
comparison across separately timed cohorts. Differences in architecture
and generated output prevent attributing the response solely to parameter
count. The [model comparison](../../evidence/nebula-model-comparison/README.md)
preserves those controls and distinctions.

Larger scalar application chunks produced the shortest measured jobs, while
changing the amount of work performed. The 30,720×1 configuration had the
lowest median job time among the eleven tested conditions in both models,
with paired speedups of 3.290–3.325× for 1.5B and 3.146–3.152× for 7B.
Relative to 2,048×1, chunk/merge calls fell from 2,837/496 to 515/14, and
generated tokens fell by 79.1% and 80.6%. The same source reports and
1,024-token maximum output allowance therefore did not define equal
generated work or an unchanged summarization graph. The shorter jobs do
not establish equal-output acceleration.

The saved traces help explain which work remains as chunk batching widens.
At requested width fifteen, mean observed chunk width was 9.36, and scalar
merges accounted for 37.8%/45.5% of unique generation time for 1.5B/7B.
Incomplete batch fill and remaining merge work are consistent with the
small upper-width gain. Their individual causal contributions were not
isolated. The [trace evidence](../../evidence/nebula-trace-analysis/README.md)
keeps logical batch-slot measures separate from physical GPU utilization
and generation timers separate from the job's critical path.

Relative to the four selected works, the project contributes a matched
application-level characterization of natural-EOS fixed-membership batching
and application chunk size, with performance linked to generated tokens,
call counts, batch fill and merge work. Parrot and Multi-Request Workflows
supply related application-level latency experiments; Energy Considerations
and BatchLLM supply resource-shape and engine-scheduling comparisons.
The project complements those results with the completed GovReport cohorts
and their traces. Differences in hardware, models, batching mechanisms and
timing boundaries prevent using the published speedup magnitudes to rank
SPARK-LLM against those systems. The
[paper comparison](comparison.md#comparison-with-the-four-selected-works)
retains the specific similarities, differences and source locations.

## Completed 14B extension

The [completed matched comparison](../../evidence/nebula-14b-comparison-run33/README.md)
includes all 33 accepted 14B timings on the same GPU and ordered reports. The
final width-eight timing lowers the 14B condition median by 10.5 seconds
(0.09%). Its median paired speedup is 1.70×. All three repeats produce identical
summaries, with the same generated-token count and peak allocator reserve.

The order of the observed condition medians stays the same. At 14B, width
twelve to fifteen saves 0.55% of median job time and increases peak reserve
from 36.59 to 39.26 GiB. The fastest median is still 6,302 seconds at
30,720×1, with a 3.08× paired speedup and 83.1% less generated work than the
short scalar baseline. The final audit passed. All 45 declared output
comparisons passed structural validation, and relative output preservation
was inconclusive.

## Scope of the conclusions

These are descriptive findings for the measured workload, software and
single-GPU execution policy. The two sweeps share a baseline and are not a
full chunk-size-by-width factorial design. Three timings reuse the same
500 source reports. The study characterizes batching and input-shape
responses within one GPU; it supplies no distributed scaling result.
Complete-job time includes initialization/warmup and output/acceptance work,
while excluding queue waiting, subsequent offline ROUGE and transfer.
Existing ROUGE remains supporting output context, and the original
output-preservation verdicts remain unchanged.

## Evidence mapping

| Conclusion | Basis in the checked comparison |
|---|---|
| Batching gains | C01; paired ratios in all 66 accepted timings. |
| Near-plateau time–memory tradeoff | C02/C12; condition medians and reserved memory, with observational trace limits. |
| Relative versus absolute model response | C05; own-model speedups and descriptive cross-model median ratios. |
| Long-chunk runtime and changed work | C03/C04; job time, generated tokens, call counts and merge graph. |
| Mechanism interpretation | C02/C07/C10; actual batch fill, merge timers and source-length associations. |
| Contribution relative to prior work | C08/C09/C11; study-specific baselines, metrics, controls and source versions. |

The [conclusion record](../../research_review/experiment9-nebula/conclusions.json)
maps the wording to the unchanged
[comparison claim ledger](../../research_review/experiment9-nebula/comparison/claims.json).
[Verification](../../results/operations/nebula-conclusions-20261118T010000Z/verification.json)
records the numerical, source-integrity, link and whitespace checks.
Remaining publication work is recorded in root [TODO](../../TODO.md).
