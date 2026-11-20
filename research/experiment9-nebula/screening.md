# Experiment 9 paper search and screening

Screened on November 17, 2026, in America/Toronto, using the unchanged
[comparison scope](scope.md). Sixteen candidate works were screened, including
relevant full-text methods and evaluation passages from seven. Four were
selected for the Experiment 9 comparison. This is a focused review, not an
exhaustive ranking of the literature.

The selection favors identifiable experiments on batching, application chunk
size, dependent summarization calls and offline inference. Hardware evaluation,
baseline definitions and timing boundaries matter more than the size or
direction of a reported speedup. The four selected works cover the closest
application structures and parameter sweeps, together with an offline engine
contrast.

## Selected works

| Work and inspected version | Closest experimental connection | Boundary of the comparison |
|---|---|---|
| **Parrot**, Lin et al., OSDI 2024. [Publisher](https://www.usenix.org/conference/osdi24/presentation/lin-chaofan). | Section 8.2 and Figures 11/14 vary chunk size and output length for long-document chain and map-reduce summarization on one A100 with LLaMA 13B. The parallel-map/dependent-reduce structure is the closest application match. | Application objectives and engine token-capacity scheduling change. This is not our fixed Transformers width sweep. |
| **Energy Considerations of Large Language Model Inference and Efficiency Optimizations**, Fernandez et al., ACL 2025. [Publisher](https://aclanthology.org/2025.acl-long.1563/). | Section 2, Sections 3.1/3.3 and Appendix E contain controlled batch-size/input-output-length sweeps, native PyTorch/Transformers and vLLM comparisons, and latency/throughput measurements. | BF16, different models, fixed-length sweeps and workload approximations differ from our natural-EOS GovReport jobs. Use its performance measurements; energy is not an Experiment 9 endpoint. |
| **BatchLLM**, Zheng et al., MLSys 2026 published proceedings. [Publisher](https://proceedings.mlsys.org/paper_files/paper/2026/hash/5b7ae1758452854dee4e962207d38304-Abstract-Conference.html). | Sections 4.1–4.3 include offline throughput experiments, single-GPU subsets, Qwen2.5-7B/14B evaluations, variable output lengths and batching ablations. | Global prefix sharing, request reordering, continuous token batching and attention changes differ from our FIFO fixed-membership batches. Its prefill chunks are not application summaries. |
| **Characterizing Performance-Energy Trade-offs of Large Language Models in Multi-Request Workflows**, Ifath and Haque, 2026; inspected arXiv v1. [Full text](https://arxiv.org/html/2604.09611v1). | Sections 4–5 and Figure 5 measure single-GPU long-document workflow sensitivity to chunk size and batch concurrency, including latency and throughput. | Sequential refinement differs from map-reduce. Sampled generation, continuous batching and `max-num-seqs` differ from our tensor-width control. Energy/token and job speed are separate outcomes. |

The [official SIGMETRICS 2026 programme](https://sigmetrics.org/sigmetrics2026/program_at_a_glance.html)
lists the Ifath/Haque work and links its full-paper DOI. The ACM page returned
403 during this review, so the inspected version is explicitly
[arXiv:2604.09611v1](https://arxiv.org/abs/2604.09611v1). Its contents are not
asserted identical to the published article or the three-page conference
abstract. BatchLLM uses the published MLSys version rather than substituting
an earlier preprint.

These are selections for experimental comparison, not measured competitors
against SPARK-LLM. No published speedup is projected onto our GPU or ranked
against our own-model baseline ratios.

## Close alternatives

| Work | Screening decision |
|---|---|
| [BlendServe](https://arxiv.org/html/2411.16102v2), ASPLOS 2026 version | A strong offline alternative, screened in Sections 6.2–6.6. Its main contrast is resource overlap and prefix-aware reordering rather than our width/application-chunk sweeps. CPU time is excluded, and additional Qwen evaluations use simulation. BatchLLM supplies the selected offline-engine contrast. |
| [SLIM](https://arxiv.org/abs/2607.29575v1), 2026 preprint | A strong saturation/profiling alternative, screened in Sections IV–VI. The selected application studies are closer to complete summarization workflows. Its kernel-level bottleneck attribution cannot be established from our batch-fill and merge-time counters. The v1 hardware description is retained as a metadata question in the ledger. |
| [To Asymmetry and Beyond](https://aclanthology.org/2023.sustainlp-1.6/), SustaiNLP 2023 | Section 3.3 and Tables 2–4 supply useful static-batch summarization/EOS measurements. Encoder-decoder architecture and structural pruning are its main treatment; the selected decoder-only studies are closer to our controls. |

These alternatives remain in the screening record. Their omission does not
mean that their results conflict with the project or that their methods are
inferior.

## Other screened candidates

The following decisions use primary abstracts or publisher/institutional
records, rather than claiming a full methods review:

| Work | Reason for not selecting it in the four-work set |
|---|---|
| [Sarathi-Serve](https://www.usenix.org/conference/osdi24/presentation/agrawal) | Serving-capacity and latency constraints; chunked prefill is a different intervention from application summarization chunks. |
| [Orca](https://www.usenix.org/conference/osdi22/presentation/yu) | Foundational iteration-level batching, with a less direct large distributed-serving evaluation. |
| [S³](https://proceedings.neurips.cc/paper_files/paper/2023/hash/3a13be0c5dae69e0f08065f113fb10b8-Abstract-Conference.html) | Output-length prediction and KV reservation are different treatments from our observed FIFO occupancy. |
| [PagedAttention/vLLM](https://arxiv.org/abs/2309.06180v1) | Foundational memory-management work, less specific than the selected parameter and workflow experiments. |
| [BatchGen](https://www.usenix.org/conference/osdi26/presentation/xu-tairan) | Cluster-scale reorganization, expert batches and offloading diverge from the one-GPU dense-model scope. |
| [NEO](https://arxiv.org/abs/2411.01142v1) | Online CPU attention/KV offloading changes the resident-GPU execution boundary. |
| [Requests of a Feather Must Flock Together](https://arxiv.org/abs/2605.06046v4) | Prefix-aware composition and learned scheduling; BatchLLM supplies the closer selected offline contrast. |
| [SmartBatchLLM](https://www.sciencedirect.com/science/article/pii/S0167819126000347) | Publisher preview emphasizes online TTFT/TPOT. Full methods and advance-publication availability by the cutoff were not verified; direct access returned 403. The December issue date alone is not treated as proof of ineligibility. |
| [Language-Aware Multi-Bin Batching for Code Summarization](https://scholar.its.ac.id/en/publications/optimizing-llm-inference-with-language-aware-multi-bin-batching-f/) | Institutional abstract identifies a plausible connection, but hardware, checkpoint and timing controls remain unverified; programming-language routing differs from GovReport input shape. |

## Evidence and inspection depth

The search used twelve discovery queries across offline batching, fixed batch
size, sequence lengths, summarization and specific candidate titles, followed
by primary-source checks and inspection of relevant experimental sections.
Existing repository research notes supplied leads, not automatic inclusion.
Third-party search hits were used for discovery rather than numerical claims.

Full-text screening establishes relevance, not a completed quantitative
extraction or reproduction. The selected papers' GPU counts, output policies,
batch definitions, baselines and timing boundaries must remain attached to
their results in the later comparison. In particular, an increase in
energy/token does not establish worse latency, and a full-engine speedup does
not isolate tensor batching.

The local [search log](../../research_review/experiment9-nebula/search-log.json),
[candidate ledger](../../research_review/experiment9-nebula/screening-ledger.json)
and [selection record](../../research_review/experiment9-nebula/selection-before-download.json)
retain versions, access limits, primary URLs, section/figure locations and
selection reasons. The selection record precedes local PDF collection. PDF
download checksums and visual file verification remain collection work;
full numerical extraction and project comparison are separate work recorded
in root [TODO](../../TODO.md).

The frozen scope, experiment settings, accepted results, report and presentation
are unchanged by this screening.
