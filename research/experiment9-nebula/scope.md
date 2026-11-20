# Experiment 9 related work comparison scope

Defined on November 17, 2026, before selecting papers for this review. The
completed project results were already known, so this is a retrospective
comparison scope, not a preregistered experiment or a new execution plan.

The review asks how GPU tensor batch width and application source-chunk size
affect offline summarization completion time, throughput and memory, and how
those responses differ between the tested Qwen checkpoints. Its evidence is
Experiment 9 on one Nebula GPU. Performance is the main concern; existing
ROUGE measurements provide supporting output context.

## Eligible project evidence

| Evidence | Role in the comparison |
|---|---|
| Completed Qwen2.5-1.5B-Instruct and Qwen2.5-7B-Instruct cohorts with a 1,024-token output cap | Primary evidence: eleven conditions and three timings per model, giving 66 accepted jobs on the same ordered 500 reports. |
| Saved traces from those 66 jobs | Mechanism evidence: batch occupancy, calls, generated lengths, padding, EOS-inactive slots, chunk/merge timers and report latency across source lengths. |
| Earlier 1.5B cohort with a 256-token output cap | Separate historical context when output allowance matters. Its timings and controls are not pooled with the primary cohorts. |
| Separately authorized matched 14B cohort | Eligible after all 33 jobs, required acceptance and checkpoint checks, full audit and declared output comparisons finish, and the local collection is checksum-verified. Partial jobs and pilot times do not enter the benchmark comparison. |

The 24-report calibration pilots and synthetic capacity checks establish
readiness under their own controls. They are not additional benchmark
repetitions. The paused 32B preparation supplies no benchmark result.

Ecetesla and AF placement, partition-count and multi-GPU scaling experiments
are outside this review. Experiment 9 measures batching and input-shape
responses within one GPU; it supplies no distributed scaling result.

## Experimental design and fixed controls

The primary cohorts contain two sweeps with one shared baseline, rather than
a full chunk-size-by-batch-width factorial design.

| Comparison | Measured settings |
|---|---|
| Batch-width sweep | 2,048 source tokens per chunk, with requested maximum widths 1, 2, 4, 8, 12 and 15. |
| Scalar chunk-size sweep | Width 1, with source-chunk limits 2,048, 4,096, 8,192, 16,384, 24,576 and 30,720 tokens. |
| Shared baseline | 2,048 tokens at width 1, measured separately for each model and timing repetition. |
| Equal nominal source volume | For example, 2,048 × 15 versus 30,720 × 1. Actual occupancy, prompt overhead, attention work, generated lengths and merge graphs can differ. |

These controls define the project side of every paper comparison:

| Control | Primary benchmark definition |
|---|---|
| Workload | Same ordered 500 GovReport source/reference pairs, totaling 5,276,717 source tokens. |
| Model identity | Pinned Qwen2.5-1.5B-Instruct and Qwen2.5-7B-Instruct revisions in the [comparison protocol](../../configs/experiments/nebula/model-comparison.json). |
| Hardware | One RTX PRO 6000 Blackwell GPU; both cohorts used physical device `GPU-7594cd02-558e-7301-e9fb-f2e0caee42ef`. |
| Software and inference | Spark 4.0.1, PyTorch 2.7.1+cu128 and Transformers 4.51.3; FP16 weights and SDPA attention. |
| Execution | Whole-document ownership, token-balanced placement, twelve Spark partitions, two reports in flight and FIFO ready-call order. |
| Batch formation | Requested maximum chunk width, no formation delay and scalar merges. Each Transformers `generate()` call has fixed batch membership; finished members are not replaced during that call. Actual width can be below the requested maximum. |
| Generation | Greedy decoding, natural EOS and a maximum of 1,024 generated tokens per chunk or merge call. A maximum is not a fixed generated length. |
| Summarization graph | Source chunks followed by ordered fixed recursive merges; singleton summaries carry forward. Merge-source ceiling 31,687 tokens within a 32,768-token model context. |
| Model reuse | Persistent initialized replica with a warmup call. KV caching within generation is distinct from sharing cached prefixes across independent requests. |
| Repetition | Three complete-job timings for each condition, using the frozen run order and each model's own baseline. |

Application chunks produce separate summaries and can change the merge graph.
An inference engine's chunked prefill divides prompt processing for a request;
matching token counts do not make these the same intervention. Likewise,
tensor batching is distinct from concatenating multiple tasks into one prompt.

## Questions and measurement boundaries

| Question | Measurements used |
|---|---|
| How does wider chunk batching change performance, and where do gains flatten? | Complete-job time, own-model paired speedups, reports/s, source tokens/s and peak reserved GPU memory across the width sweep. |
| How does longer scalar input change the amount and duration of work? | Job time alongside chunk/merge calls, generated tokens, final output lengths and the number of reports requiring merges. |
| How does batching response differ between models? | Each model's speedups and memory curve, with cross-model absolute timings described separately. |
| What do the traces suggest about the observed responses? | Actual batch widths, full-batch fractions, padding, EOS-inactive slots, unique generation timers and paired report latency across source-length groups. |

The primary endpoint is `complete_job_seconds`. Its clock starts before
configuration loading and stops after the acceptance record is written. It
includes preparation, initialization/warmup, document execution, output writing
and trace verification within that boundary. GPU scheduler queue waiting,
later offline analysis/ROUGE scoring and archive transfers are outside it.

Reports/s is 500 divided by complete-job seconds. Source tokens/s uses the
5,276,717 source tokens and the same denominator. Generated tokens/s divides
all generated chunk and merge tokens, including intermediate summaries, by
complete-job seconds. It is not interchangeable with a decoding-only token rate.

Report latency runs from worker-side document start to completion and excludes
initialization. Its intervals overlap for reports in flight, so they are not
additive components of complete-job time. Generation timers count each shared
tensor batch once and remain separate from job time. Peak reserved GPU memory
is not the same measure as sampled device memory use.

EOS-inactive slots are logical positions after a batch member finishes while
other members continue. Their percentage is not a measurement of physical GPU
idle time. Padding, inactive slots and sampled utilization retain their own
definitions and denominators in the [trace procedure](../../docs/guides/analyze-nebula-traces.md).

## Observations available for comparison

The [checked model comparison](../../evidence/nebula-model-comparison/README.md)
and [trace analysis](../../evidence/nebula-trace-analysis/README.md) provide
these starting observations. Paper selection must also seek differing results
and mechanisms that could limit their transfer.

| Observation | Project result and interpretation |
|---|---|
| Wider batching | Width fifteen gives paired complete-job speedups of 1.450–1.465× for 1.5B and 1.754–1.756× for 7B against their own 2,048 × 1 baselines. |
| Upper-width plateau | Width twelve to fifteen changes median job time by about 0.2% for each model. Three timings do not establish a material benefit beyond twelve. |
| Occupancy and scalar work | At requested width fifteen, mean chunk width is 9.36 and 20.1% of chunk batches are full. Scalar merges account for 37.8%/45.5% of unique generation time for 1.5B/7B. These associations do not isolate the cause of the plateau. |
| Long scalar input | Moving from 2,048 × 1 to 30,720 × 1 reduces chunk/merge calls from 2,837/496 to 515/14 and generated tokens by 79.1%/80.6% for 1.5B/7B. Shorter jobs therefore execute a different summarization graph and amount of generated work. |

## Boundary for selecting papers

Select at most four distinct works by the similarity of their evaluated
experiments or ablations. Existing citations and preliminary candidate names
do not determine inclusion. Prefer, in order:

1. Offline GPU inference experiments measuring batch-width, sequence-length,
   memory or batch-completion effects with stated controls and baselines.
2. Dependent chunk-and-merge or map–reduce summarization experiments that
   measure application completion time and batching behavior.
3. Serving-system experiments that directly explain a relevant mechanism,
   such as padding, variable ending lengths, batch refill or scalar work,
   with an explicit limit on transfer to this offline workload.

Use primary papers and identify the inspected version, experimental section,
hardware, model, workload, timing boundary and baseline. Publicly available
work through November 17, 2026 is eligible; distinguish published articles
from preprints and measured hardware experiments from simulation. A full-system
speedup is not automatically evidence for one batching mechanism.

Training-only batching, accuracy-only studies, prompt concatenation without
relevant GPU measurements, and placement or multi-GPU scaling without an
applicable batching experiment do not qualify as the main comparison. An
abstract or product claim alone cannot support a numerical comparison. Select
fewer than four when additional works add only distant context.

## Rules for comparing results and contributions

Within each project model, pair the candidate and scalar baseline from the
same timing repetition before summarizing speedups. The model cohorts ran at
different times; repetition numbers do not create cross-model timing pairs.
Checkpoint architecture and generated lengths also differ, so model comparisons
do not isolate parameter count.

Retain each paper's own baseline, denominator and evaluation boundary. Compare
the direction of effects, mechanisms, parameter ranges and conditions under
which gains flatten or reverse. Different GPUs, models, workloads and software
do not support ranking systems by raw seconds or by the magnitude of their
published speedups. A direct performance-superiority claim would require a
matched comparison that Experiment 9 has not measured.

Use descriptive medians, paired-speedup ranges and all three timings. The
33,000 report timings reuse the same 500 reports; neither timing repetitions
nor the 11,000 report/condition medians are independent workload samples.
Trace associations support explanations to investigate, not isolated causal
effects. Equal nominal source volume does not establish equal computation.

Assess contributions as shared observations, different experimental controls,
different measured outcomes, additional evidence or unresolved comparisons.
Describe stronger measurement coverage only where the inspected paper supports
that distinction. A targeted search does not establish novelty or absence of
prior work.

ROUGE remains supporting reference-overlap evidence. Preserve the existing
inconclusive output-preservation verdicts and acceptance checks. New manual
summary review, factuality-evaluator work and model-quality ranking are outside
this performance review.

## Records and source definitions

Keep the selected paper PDFs, download/version/checksum register and detailed
extractions in local `research_review/experiment9-nebula/`. This tracked scope
and the [research index](../README.md) retain the review's durable definition.
All remaining work is recorded in root [TODO](../../TODO.md).

The [eleven-condition specification](../../configs/experiments/nebula/input-shape.toml),
[base configuration](../../configs/nebula.toml),
[analysis protocol](../../configs/experiments/nebula/analysis.json) and checked
evidence linked above supply the project controls and measurements. The
[14B continuation procedure](../../docs/guides/nebula-14b-benchmark.md) supplies
its completion requirements. This scope changes no frozen inputs, accepted
results or pipeline behavior.
