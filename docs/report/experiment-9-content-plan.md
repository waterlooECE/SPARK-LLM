# Experiment 9 report content plan

Evidence checked on November 23, 2026. Allocate roughly **40% to scalability,
40% to performance and 20% to correctness**. Experiment 9 covers batch width,
input length and model size on one GPU. Use the assigned Experiment 1–8
sections for distributed placement and GPU-count scaling.

## Experiment 9 priorities

1. **Lead with short-chunk batching and the width-12 plateau.** Start with the
   completed 99-job comparison across Qwen2.5-1.5B, 7B and 14B. It uses the same
   500 ordered GovReport reports and physical Nebula GPU, 12 token-balanced Spark
   partitions, a two-report FIFO window, scalar merges and a 1,024-token output
   cap. Each speedup uses the same model and repetition's 2,048×1 baseline.
   At 2,048×15, paired speedups are **1.45–1.47×**, **1.75–1.76×** and **1.75–1.77×**,
   respectively. Total generated tokens change by less than 0.2% for 1.5B and
   7B and by 0.82% for 14B. From width 12 to 15, median job time improves by
   only **0.20%, 0.18% and 0.55%**, while peak PyTorch reserve rises from
   **6.12 to 6.45**, **20.42 to 21.92** and **36.59 to 39.26 GiB**. All three
   models achieve mean width **9.36**, with **20.1%** full chunk batches.
   Scalar merges take **37.8%, 45.5% and 36.1%** of measured generation time.
   Present these counters as observations consistent with the plateau. The
   14B cohort is complete at 33 of 33, and its width-15 median is **3.05 hours**
   versus 2.28 for 7B and 1.37 for 1.5B. Include 14B in the shared results
   figure and endpoint table. [Completed three-model comparison](../../evidence/nebula-14b-comparison-run33/README.md) · [Three-model traces](../../evidence/nebula-trace-analysis-three-models/README.md) · [Existing performance figure](figures/nebula-14b-performance.pdf)

2. **Show the highest measured report throughput and explain the change in
   work.** With 30,720×1, median paired speedups are **3.30×, 3.15× and 3.08×**.
   From 2,048×1, throughput rises from **250 to 826**, **125 to 393** and
   **93 to 286 reports/hour**, respectively. Report throughput here is 500
   divided by median complete-job hours. Chunk calls fall from **2,837 to
   515**, reports needing a merge from **494 to 14**, and generated tokens by
   **79.1%, 80.6% and 83.1%**. Describe this as an end-to-end change in the
   summarization pipeline. If discussing arithmetic work, the trace-derived
   FLOP model estimates long-scalar total logical work at **+0.9%, −8.3% and
   +0.8%** versus short scalar. It estimates more attention work on longer
   prompts. Label these as software estimates and keep measured job time and
   call counts as the main evidence. [Endpoint table](tables/nebula-three-model-endpoints.tex) · [Generated work and memory](figures/nebula-14b-work-memory.pdf) · [FLOP estimate method and data](../../evidence/nebula-flop-estimates/verification.json) · [Run-level FLOP estimates](../../evidence/nebula-flop-estimates/runs.csv)

3. **Add the streaming follow-up as the test of whether better batch fill
   helps.** On the same 500 reports with 1.5B and width 15, removing the
   report window raises mean width from **9.36 to 14.78** and reduces physical
   chunk batches from **303 to 192**. Median job time rises from **82.4 to
   86.1 minutes**. Across the cohorts, median chunk generation falls by
   about **96 seconds** and median scalar-merge generation rises by about
   **307 seconds**. This is a comparison of three new timings with three
   saved controls measured at different times. The timing ranges and stage
   counters belong beside the medians. The result covers report streaming
   between fixed-membership GPU calls. [Verified streaming follow-up, local record](../../results/analysis/nebula-document-streaming-20261123T015500843585Z/verified-outcome.json) · [Saved fixed-window trace timings](../../evidence/nebula-trace-analysis/batch-runs.csv)

4. **Pair final length with overlap and source coverage.** From 2,048×1 to
   30,720×1, median final generated length drops from **539 to 391**,
   **464 to 340** and **260 to 193 tokens** for 1.5B, 7B and 14B. Mean ROUGE-L
   F1 rises slightly for all three, with higher precision and lower recall.
   The long endpoint changes **494 of 500** summaries in each model. Width 15
   changes **294, 337 and 316** summaries, respectively, with absolute mean
   ROUGE-L F1 shifts below 0.001. All **135** required pairs pass structural
   validation, and relative output preservation remains inconclusive. Repeated
   timings within each condition produce identical text. [Saved output comparison](figures/nebula-14b-output.pdf) · [Final-call trace data](../../evidence/nebula-trace-analysis-three-models/report-medians.csv) · [Completed campaign audit and comparison](../../evidence/nebula-14b-comparison-run33/README.md)

   Use the **14 reports above 30,720 source tokens** as one focused correctness
   result. Comparing the saved 1.5B scalar outputs, 8,192-token chunks fully
   cover **16 of 42** preselected findings versus **7 of 42** at 30,720.
   Each setting has **14 of 28** selected claims fully supported. The source
   contradicts **9** selected claims at 8,192 and **6** at 30,720. This
   single-review comparison shows a coverage gain alongside a factual support
   trade-off on these reports. Use one sentence in the text and retain the
   individual ratings as evidence. [Paired source review, local record](../../results/quality-review/nebula-longest-8192-30720-20261123/comparison.json)

## Supporting results outside the main Experiment 9 matrix

1. **Explain the output cap in Methods.** In the disjoint 24-report
   calibration, going from 256 to 512 improves mean ROUGE-1/2/L in all six
   model-and-shape combinations. Going from 512 to 1,024 reduces final cap
   hits in all six, lowers ROUGE-L in five, and increases observed job time
   by **7–41%**. This explains the common choice of 1,024 to reduce clipping
   at the tested memory capacity. State that each condition had one timing
   and that the larger cap also changed the short-input merge graph.
   [Output-budget calibration](../../evidence/nebula-output-budget/README.md)

2. **Use one verified factual error to explain the quality limit.** In the
   earlier 256-token cohort, the saved width-15 summary says H.R. 5576 was
   signed into law. The source says action was incomplete and identifies
   H.J.Res. 20 as the enacted funding measure. This gives a concrete example
   of what structural checks and lexical overlap leave unresolved. The
   30-report masked review is still unscored. The automated source-consistency
   pilot covers 24 reports for 1.5B, so a short methods or appendix reference
   is sufficient. [Source-checked example NQ02](../../evidence/nebula-input-shape/quality-review/README.md#verified-examples) · [Masked review status, local record](../../results/quality-review/nebula-model-quality-20261116T230904Z/status.json) · [Automated pilot](../../evidence/nebula-quality-metric-1024/README.md)

3. **Keep the Nebula GPU pilots as supporting evidence.** The four 24-report
   merge-width pilots take **313.2, 303.8, 300.4 and 299.6 seconds** at widths
   1, 2, 4 and 6. The last two reach the same realized maximum of three
   merges. The separate 30,720-token pilots take **195.8 versus 463.2
   seconds** at chunk widths 1 and 2. Width 2 adds **151,366 input-padding
   tokens**. The full 500-report width comparison was **1 of 6 verified** when
   this plan was prepared. Use the pilot numbers as pilot observations.
   Include a benchmark conclusion after validating all six timings and three
   output comparisons. [Verified pilot snapshot, local record](../../results/analysis/nebula-experiment9-followups-20261123.json) · [Full width comparison design](../../configs/experiments/nebula/long-chunk-batching-analysis.json)
