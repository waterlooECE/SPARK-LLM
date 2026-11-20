# Experiment 9 comparable experiment matrix

Extracted November 17, 2026, against the unchanged [comparison scope](scope.md).
The matrix contains fifteen experimental subsets: three from the completed
Nebula 1.5B/7B evidence and twelve from the four [collected works](collection.md).
Rows from one study share inputs or controls; they are not independent studies
or additional benchmark repetitions.

Each row retains its own baseline, metric and timing boundary. The matrix
supports comparison of parameter responses and experimental controls.
It does not rank systems across different GPUs, models or workloads.

## Matrix

Project values separated by a slash are **1.5B / 7B**, in that order.
Paper page numbers below are PDF pages, counting the USENIX cover.
Published numerical values are printed annotations, table entries or author
text. Curve heights were not digitized. A qualitative result supplies no
numerical speedup.

| Experiment and source location | Hardware, workload and varied parameters | Baseline, clock and repetition | Extracted result | Connection and comparison boundary |
|---|---|---|---|---|
| **N1** [Nebula](../../evidence/nebula-model-comparison/README.md): Requested chunk-width sweep. [accepted timings](../../evidence/nebula-model-comparison/runs.csv). | 500 GovReport reports; Qwen2.5 1.5B/7B; one Blackwell GPU. Widths 1, 2, 4, 8, 12, 15 at 2,048 source tokens. | Own-model, same-repetition 2,048×1 baseline; three timings; complete-job clock includes initialization/warmup. | Width 15: 1.450–1.465× / 1.754–1.756×. Median job seconds 7,190.15→4,943.76 / 14,401.54→8,206.18. Width 12→15: about 0.2% less time. | Primary width curve. Reserved memory 5.369→6.447 / 16.240→21.924 GiB at endpoints; generated output is not fixed. |
| **N2** [Nebula](../../evidence/nebula-model-comparison/README.md): Scalar application chunk-size sweep. [accepted timings](../../evidence/nebula-model-comparison/runs.csv). | Same models/GPU/reports; scalar source chunks 2,048, 4,096, 8,192, 16,384, 24,576, 30,720. | Own-model 2,048×1; three timings; same complete-job clock. | 30,720×1: 3.290–3.325× / 3.146–3.152×. Calls 2,837/496→515/14; generated tokens fall 79.1%/80.6%. | Application chunks, not prefill chunks. Shorter jobs execute less generated work and fewer merges; equal-output throughput is not established. |
| **N3** [Nebula](../../evidence/nebula-model-comparison/README.md): Trace explanation of width plateau. [trace evidence](../../evidence/nebula-trace-analysis/README.md). | Saved traces from N1/N2; no new inference or extra timing replicates. | Unique generate() timers and logical batch slots; separate from complete-job and overlapping report clocks. | At width 15: mean 9.36, 20.1% full; scalar-merge timer share 37.8%/45.5%; EOS-inactive slots 55.1%/37.5%. | Descriptive mechanism evidence. Slot inactivity is not measured GPU idle time; no causal scheduler ablation. |
| **P1** [Parrot](../../research_review/experiment9-nebula/papers/2024-lin-parrot-osdi24.pdf#page=11): Chain-summary length sweeps. PDF pp. 11; Fig. 11a, Fig. 11b. | One A100 80GB, LLaMA 13B; ten >20k-token documents. Chain chunks 512–2,048; separate output targets 25–100. | Mean document E2E latency; vLLM/HuggingFace API baselines; modeled request network delay. Repeat count not specified. | vLLM/Parrot ratio 1.38→1.11× as output target grows; chunk-sweep annotations 1.19–1.21×. | N2 application-chunk context. Sequential refinement and changed orchestration/engine; companion fixed lengths not fully specified. |
| **P2** [Parrot](../../research_review/experiment9-nebula/papers/2024-lin-parrot-osdi24.pdf#page=12): Map-reduce length sweeps. PDF pp. 11, 12; Fig. 14a, Fig. 14b. | Same A100/LLaMA/ten documents as P1; parallel maps plus dependent reduce; same chunk/output sweeps. | Mean document E2E; baseline vLLM active-token capacity 4,096; task-group-aware Parrot changes the scheduling objective. | Output-sweep ratios 1.70–2.37×; chunk-sweep ratios 1.96–2.16× versus baseline. | Closest graph to N1/N2. Between-system objective/capacity changes; not a measured width-1→15 effect. |
| **E1** [Energy Considerations](../../research_review/experiment9-nebula/papers/2025-fernandez-energy-considerations-acl.pdf#page=4): Controlled length × batch measurements. PDF pp. 4, 14; Fig. 2, Fig. 10, Fig. 11. | A6000, BF16, PG19 lengths. Figure 2 widths 1/8/64/128; Appendix 1/8/64. Study ranges to 32k input/4k output. | Post-warmup sample inference; 1,024 examples, three-run means. Fixed output options 8/64 and input options 64/512. | Length/batch-dependent prefill and decode energy curves. These plots supply no numerical job-time or throughput values. | N1/N2 parameter-control context. Energy is not a performance speedup; per-plot checkpoint is unspecified. |
| **E2** [Energy Considerations](../../research_review/experiment9-nebula/papers/2025-fernandez-energy-considerations-acl.pdf#page=5): Backend, compilation and feasible batch width. PDF pp. 5, 14; Fig. 5, Fig. 9. | Three single-GPU platforms; PyTorch ±compile; vLLM ±CUDA graphs; widths to each backend limit, output 64. | Same post-warmup three-run protocol; native PyTorch baseline. | Authors report throughput/memory-capacity benefits. Figure 5 shows energy and a feasible-width boundary; no performance percentage inferred. | Explains why software/memory controls matter for N1/N3. No matched vLLM comparison exists in our cohort. |
| **B1** [BatchLLM](../../research_review/experiment9-nebula/papers/2026-zheng-batchllm-mlsys.pdf#page=7): Offline uniform/Poisson microbenchmarks. PDF pp. 7, 8; Fig. 6a, Fig. 6b, Fig. 6e. | A100 80GB; Llama-8B/Qwen2.5-14B; 6,400 requests. Prefix/distinct 2000/200, 2000/1000, 1000/1000; sharing degree 4/16; output 100. | Request-set E2E throughput; Figure 6 normalizes to plain vLLM; best vLLM uses prefix cache + chunked prefill. | Higher normalized throughput in selected panels; exact per-bar numbers are not printed and were not digitized. | Offline/input-shape link. Sharing degree is not tensor width; prefix reuse and engine scheduling change together. |
| **B2** [BatchLLM](../../research_review/experiment9-nebula/papers/2026-zheng-batchllm-mlsys.pdf#page=8): Prefix length and sharing-degree sensitivity. PDF pp. 8, 10; Fig. 7, Fig. 9. | A100 80GB/Llama-8B; 6,400 requests. Shared prefix 2k/4k/8k/16k; sharing degree 2/4/8/16; distinct 200 and output 100. | Best vLLM or SGLang; same request-set throughput boundary. | 16k prefix/degree 16: reported 10.8× / 9.5×; token reuse 92.6% vs 6.3% / 5.2%. | N2 contrast: common-prefix reuse is a different intervention from application chunk size. No transfer of the speedup magnitude. |
| **B3** [BatchLLM](../../research_review/experiment9-nebula/papers/2026-zheng-batchllm-mlsys.pdf#page=8): Industry snippet throughput. PDF pp. 8, 9, 10; Fig. 8, Table 1. | A100/fine-tuned Qwen2.5-7B; 8,000 snippets; mean prefix/distinct ~1,570/30; mean sharing degree ~3. | Best vLLM 0.6.4 +prefill/+prefix cache; request-set throughput. Preprocessing clock inclusion not fully specified. | Table 1 A100 6.71→8.67, printed 1.30×; rounded-entry ratio 1.292×. Table throughput unit is unstated; KV usage about 50%. | Offline/Qwen-7B link. Different fine-tuning, outputs and graph; KV pool occupancy is not reserved GiB. |
| **B4** [BatchLLM](../../research_review/experiment9-nebula/papers/2026-zheng-batchllm-mlsys.pdf#page=9): Heavy-tailed output-length case. PDF pp. 9; Table 2. | Qwen2.5-7B FP16; 320 requests, 20×16 prefix groups; input 2,000+200; Pareto outputs 10–512; token budget 2,048. | Table 2 E2E request throughput versus vLLM. GPU and repeat count not identified for this case. | 5.26→17.02 requests/s; printed 3.2×. | N3 variable-ending context. Full optimized engine comparison, not an isolated batching effect or matched hardware result. |
| **B5** [BatchLLM](../../research_review/experiment9-nebula/papers/2026-zheng-batchllm-mlsys.pdf#page=11): Token-supply trace and token-batching ablation. PDF pp. 3, 10, 11; Fig. 2, Fig. 10, Table 4. | Qwen2.5-7B; 3,000 queries for Table 4. Token-batching toggle; Figure 10 separately disables prefix sharing. | Within-engine disabled setting; Table 4 omits units and does not identify GPU for the case. | vLLM+c 5.79→5.94; BatchLLM 8.16→8.47. Derived changes +2.59%/+3.80%; token-supply valleys reduced. | N3 mechanism comparison. Not the 3.2× full-system result; token counts per iteration are not GPU utilization. |
| **W1** [Multi-Request Workflows](../../research_review/experiment9-nebula/papers/2026-ifath-multi-request-workflows-arxiv-v1.pdf#page=19): Chain-summary application input sweep. PDF pp. 18, 19; Fig. 5 first row. | A100 40GB/Llama-2-7B; ten >36k-token documents; sequential refinement; application chunks 500/1,000/1,500/2,000. | vLLM 0.9.1 versus Parrot; first request→last workflow response; ten-repeat means with 95% CIs. | Larger chunks lower latency in both systems; vLLM lower than Parrot. Figure values remain qualitative; no digitized seconds. | N2 application-chunk link. Fixed companion settings and actual truncation cap are unstated; throughput clock is ambiguous. |
| **W2** [Multi-Request Workflows](../../research_review/experiment9-nebula/papers/2026-ifath-multi-request-workflows-arxiv-v1.pdf#page=19): Chain-summary output-allowance sweep. PDF pp. 18, 19; Fig. 5 second row. | Same A100/Llama/documents; output settings 25/50/75/100; sampled decoding temperature 0.7, top-p 1. | Same workflow latency/repeats; §4.3 throughput says decode-only, but Listing 1 divides by workflow time. | Latency rises and plotted throughput falls with longer output settings; no graph-digitized effect sizes. | N2/N3 generated-work context. Output setting is not observed output length; exact EOS/length enforcement is unstated. |
| **W3** [Multi-Request Workflows](../../research_review/experiment9-nebula/papers/2026-ifath-multi-request-workflows-arxiv-v1.pdf#page=19): Chain-summary request-concurrency sweep. PDF pp. 18, 19, 20; Fig. 5 third row, Fig. 6. | Same A100/Llama/documents; max-num-seqs 1/2/4/8/16/32; fixed max-num-batched-tokens (value unstated). | Same workflow latency and ten repeats; request concurrency per iteration is the varied control. | Latency falls overall; throughput rises overall (Parrot not monotonic). Both OOM at 32. Figure 6 mean GPU utilization 90.1%/63.3%. | N1/N3 saturation/memory link. Dynamic refill and concurrency differ from fixed tensor width; OOM is infeasibility, not a zero-time measurement. |

## Shared controls and measurement definitions

**Nebula N1–N3.** The same ordered 500 GovReport reports contain 5,276,717
source tokens. Both pinned Qwen2.5 Instruct revisions ran on the same physical
RTX PRO 6000 Blackwell GPU with FP16/SDPA, Spark 4.0.1, PyTorch 2.7.1+cu128
and Transformers 4.51.3. Whole-document ownership, token-balanced placement,
twelve partitions, two reports in flight, FIFO calls and scalar recursive merges
remain fixed. Each `generate()` tensor has fixed membership, without refill.
Greedy generation stops at natural EOS or the 1,024-token allowance.

Complete-job time includes preparation, initialization/warmup, execution,
output writing and acceptance/trace checks. Queue waiting, later ROUGE/analysis
and transfer are excluded. Reports/s and source tokens/s use that clock;
generated tokens/s includes intermediate chunk and merge output.
Report latency and unique generation timers have different boundaries.
The [protocol](../../configs/experiments/nebula/model-comparison.json) pins
revisions and controls; the
[trace procedure](../../docs/guides/analyze-nebula-traces.md) defines slots and timers.

The two six-setting sweeps share their baseline, giving eleven conditions
and 33 timings per model, not 36. N3 reuses those jobs. Repeated timings and
report-condition observations reuse the same 500 sources. The matrix admits
only the two already audited cohorts; no 14B partial results, readiness
pilots, earlier 256-token jobs or distributed studies are included.
Model architecture and natural generated lengths differ, so the model
contrast does not isolate parameter count. Existing ROUGE and inconclusive
output-preservation decisions are retained without adding a quality ranking.

**Parrot P1–P2.** Section 8.1 specifies A100 80GB, CUDA 12.1 and cuDNN 8.9.2.
Section 8.2 uses LLaMA 13B and ten Arxiv-March documents longer than 20,000
tokens. The setup injects 200–300 ms random request delays and uses
GPT-4-derived response lengths for performance emulation. Dtype, exact
checkpoint/software revisions, sweep companion values, timing-repeat count
and cold-start treatment are not specified for these figures.
Figure 11's axes identify output length in panel a and chunk size in panel b;
the adjacent prose reverses those panel references. The matrix follows the axes.

**Energy Considerations E1–E2.** Section 2 specifies BF16, truncated PG19
inputs, three-run means and warmup of up to twenty batches, reduced to four
for Qwen-32B. Inference metrics cover 1,024 examples; widths over 256 use
4,096 examples and normalize. Although the testbed nodes contain eight GPUs,
the matrix uses the identified single-GPU cases and excludes tensor-parallel
results. The method's 32k/4k ranges do not imply every combination is feasible.
The selected figures do not map each curve unambiguously to a checkpoint.
Their energy ordinates and the modeled offline energy results in Section 4
are not measured complete-job performance effects.

**BatchLLM B1–B5.** The baseline generally uses vLLM 0.6.4 with prefix caching
and chunked prefill, with a 2,048-token budget. Individual Figure 6 bars are
normalized to plain vLLM; those are distinct from ratios against its best
configuration. The matrix excludes the two-GPU and 70B settings from B1;
the paper's aggregate A100 speedup range is not assigned to Qwen-14B alone.
Only B4 explicitly supplies FP16 for its case. The selected evaluation does
not give end-to-end repeat counts, uncertainty or complete cold-start clocks.
Table 2 and Table 4 do not explicitly identify their GPU.

A sharing degree counts requests with a common prefix. A token-batch counts
tokens processed in one engine iteration. Neither is Nebula's fixed tensor
width. Global prefix grouping, request reordering, token batching and attention
kernels change together in the main comparisons. B5's within-engine toggle
is kept separate from B4's full-engine ratio. Table 1 and Table 4 omit units;
their raw values retain that qualification. Table 1 prints 1.30× for the
A100 case; its rounded entries give 8.67/6.71 = 1.292×. B5's
+2.59%/+3.80% are calculations from rounded table entries, not printed
job-time reductions. Table 1's separate MI200 values remain in the detailed
record and are not pooled with A100. The approximately 50% KV usage is
distinct from Nebula's peak reserved GiB.

**Multi-Request Workflows W1–W3.** The retained source is the full
arXiv:2604.09611v1, rather than an asserted copy of the ACM article.
Sections 4–5 specify one A100 40GB, Llama-2-7B as reported, vLLM V1 0.9.1,
temperature 0.7, top-p 1.0 and ten-repeat means with 95% intervals.
Precision, exact checkpoint/Parrot revision, document truncation cap and several
fixed companion values are not supplied. Workflow latency spans first
submission through the last response; Listing 1 initializes the backend
outside its workflow window.

The throughput definition in Section 4.3 says generation-phase tokens/s,
whereas Listing 1 divides generated tokens by the workflow monitor time.
This ambiguity remains attached to W1–W3; no rate is converted to our
complete-job throughput. Figure 5's width-32 OOM markers are infeasible
configurations, not zero throughput or zero latency. Its batch control is
`max-num-seqs` under a fixed but unstated `max-num-batched-tokens` value,
not fixed-membership tensor width. Figure 6's utilization means are author
reports, averaged over ten runs, and are not interchangeable with N3's
EOS-inactive slot fractions. RQ2's increasing summarization energy/token
does not establish slower RQ3 jobs; Figure 5 shows lower latency overall
as concurrency increases.

## Detailed extraction and verification

The local [structured matrix](../../research_review/experiment9-nebula/extraction/experiment-matrix.json)
is the full field-level record: hardware, model, workload, varied/fixed controls,
generation policy, batching definition, baseline, clock, repetitions,
numeric evidence type, locators and missing details. It retains all three
project timings and paired speedups at every condition, alongside explicitly
labeled calculations from rounded paper entries.

The [source bindings](../../research_review/experiment9-nebula/extraction/source-bindings.json)
bind the original PDFs, inspected text pages and local project artifacts.
The [verification record](../../research_review/experiment9-nebula/extraction/verification.json)
covers the numerical transcription, twelve rendered experimental pages,
project calculations, links and unchanged prior evidence. Original collection
records and campaign assets retain their bytes. Remaining interpretation and
publication tasks are recorded only in root [TODO](../../TODO.md).
