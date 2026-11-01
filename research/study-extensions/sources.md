# Source register for study extensions

Reviewed on **2026-10-31**. All external entries below are primary papers,
publisher pages, author artifacts, or official documentation. An abstract-only
entry supports a research lead, not an independently checked benchmark result.
Selected full-text inspection is identified explicitly. No result below is a
project measurement or a compatibility finding for the ecetesla machines.

## Scheduling, batching, and dependency information

### S01 Orca

Yu et al., OSDI 2022.
[Publisher page](https://www.usenix.org/conference/osdi22/presentation/yu).
Inspected: publisher abstract and description of iteration-level scheduling.

Schedules at generation-iteration granularity and uses selective batching.
Its evaluation concerns GPT-3 175B, rather than this project's small replica.
Supports the continuous-batching mechanism; it does not quantify a gain for
Qwen1.5B or Spark. A fixed `generate()` batch is a different execution treatment.

### S02 PagedAttention and vLLM

Kwon et al., SOSP 2023, arXiv revision 1.
[Paper](https://arxiv.org/abs/2309.06180v1).
Inspected: abstract and memory-management motivation.

Paged KV allocation targets fragmentation, over-reservation, and duplication,
and permits state sharing. Published throughput comparisons are system-level
results on other models and serving workloads. They do not prove that cache
waste dominates a width-four 2K-input workload or that a contemporary engine
fits an 8 GiB budget. Paging and iteration-level scheduling are distinct ideas.

### S03 Sarathi-Serve

Agrawal et al., OSDI 2024.
[Publisher page](https://www.usenix.org/conference/osdi24/presentation/agrawal),
[full text](https://www.usenix.org/system/files/osdi24-agrawal.pdf).
Inspected: abstract, sections 4.3–5.1, Tables 1–3.

Combines chunked prefill with scheduling of decode and prefill work. Evaluates
Mistral-7B, Yi-34B, LLaMA2-70B, and Falcon-180B on A100/A40 configurations,
including a summarization-derived request-length trace. Its primary capacity
metric is constrained by serving latency targets, unlike our offline makespan.
Prefill chunks are not independent application summaries.

### S04 Parrot

Lin et al., OSDI 2024.
[Publisher page](https://www.usenix.org/conference/osdi24/presentation/lin-chaofan),
[full text](https://www.usenix.org/system/files/osdi24-lin-chaofan.pdf).
Inspected: abstract, section 8.1 and document-summarization discussion in 8.2,
especially Figures 11–14.

Exposes relationships between application requests to improve application-level
execution. Includes chain and map-reduce summarization, making this especially
relevant prior work. The shown single-engine map-reduce example uses A100 and
LLaMA 13B. Its semantic-variable runtime and request objectives differ from our
fixed Spark graph. Dependency-aware summarization scheduling is already studied.

### S05 BlendServe

Zhao et al., ASPLOS 2026; arXiv revision 2, 2026-06-05.
[Full text with publication metadata](https://arxiv.org/html/2411.16102v2).
Inspected: sections 5.5–6.6, especially setup, disaggregation comparison,
sensitivity methodology, and hardware/model descriptions.

Combines offline request reordering, resource overlap, and prefix sharing.
The main hardware experiments use large Llama models on A100 80GB systems and
synthetic trace mixtures. Some sensitivity and other-model results use a
profile-guided simulated backend; Qwen-family inclusion is not equivalent to
a direct Qwen1.5B hardware measurement. Section 6.3 also supplies a useful
counterexample to treating latency-oriented disaggregation as an automatic
offline-throughput improvement. No published speedup is projected onto our GPUs.

### S06 BatchGen

Xu et al., OSDI 2026.
[Publisher page](https://www.usenix.org/conference/osdi26/presentation/xu-tairan),
[full text](https://www.usenix.org/system/files/osdi26-xu-tairan.pdf).
Inspected: abstract, sections 5.5–6.3, including Table 3 and testbed description.

Represents sequences as event-driven coroutines with dynamic reorganization.
Its evaluated testbed spans 8–128 H20/H200 GPUs, high-speed interconnects, and
large MoE models. The 6K-sequence examples include 8K-input/2K-output and
2K-input/8K-output regimes. Transfer, offload, and expert-batching results cannot
be assumed for our dense model and short outputs. It supplies recent offline
execution ideas, not a recommendation to reproduce the entire architecture.

### S07 S3

Jin, Wu, Brooks, and Wei, NeurIPS 2023.
[Publisher abstract](https://proceedings.neurips.cc/paper_files/paper/2023/hash/3a13be0c5dae69e0f08065f113fb10b8-Abstract-Conference.html).
Inspected: abstract only.

S³ predicts output length for scheduling and memory utilization, with handling of
mispredictions. Supports investigating predicted demand while keeping actual
output requirements. Abstract-level evidence does not supply a suitable
predictor, error tolerance, or gain for GovReport. Actual held-out generated
length cannot be used as an input to a practical scheduler.

### S08 SGLang

Zheng et al., arXiv revision 2, 2024-06-06.
[Full text](https://arxiv.org/html/2312.07104v2).
Inspected: RadixAttention description in section 3 and setup in section 6.1.

Uses a radix tree for reuse of shared prefix KV state across structured
programs. Evaluated open-weight models range from 7B to 70B; most experiments
use A10G 24GB, with additional A100 experiments. The mechanism motivates an
exact-prefix comparison, but the reuse ceiling depends on our prompt's actual
shared-token fraction. It is not whole-summary memoization.

## Inference and application alternatives

### S09 FlashAttention

Dao et al., NeurIPS 2022; arXiv revision 2.
[Paper](https://arxiv.org/abs/2205.14135v2).
Inspected: abstract and IO-aware exact-attention motivation.

Uses tiling to reduce attention-related memory traffic. The prominent abstract
speedups concern training workloads, not our generation pipeline. The project
already specifies SDPA, so adding a package named FlashAttention is not by
itself a comparison against an unoptimized attention baseline.

### S10 Speculative decoding

Leviathan, Kalman, and Matias, ICML 2023.
[Published paper](https://proceedings.mlr.press/v202/leviathan23a.html).
Inspected: published abstract and exact-decoding formulation summary.

Proposes multiple candidate tokens and verifies them with the target model,
preserving the intended target distribution through the algorithm. The published
demonstration uses T5-XXL, not our model or batches. This provides the conceptual
verification basis for speculation; source-grounded prompt lookup is separately
described by S18. Exactness is not a universal runtime speed guarantee.

### S11 KIVI

Liu et al., ICML 2024.
[Published paper](https://proceedings.mlr.press/v235/liu24bz.html).
Inspected: published abstract and key/value quantization distinction.

Uses asymmetric two-bit cache quantization, with per-channel keys and per-token
values. Evaluates Llama-family, Falcon, and Mistral models. Storage and throughput
results motivate a cache study, but neither the stated total-memory reduction
nor batch increase transfers directly to Qwen's small grouped-query cache or
our merge workflow.

### S12 TurboQuant

Zandieh et al., arXiv revision 1, 2025-04-28.
[Paper](https://arxiv.org/abs/2504.19874v1).
Inspected: abstract and algorithm description; this register cites the inspected
arXiv version rather than treating later publicity as another experiment.

Uses random rotation and scalar quantization for vector distortion objectives,
including KV applications. Its quality claims refer to the tested setups.
They do not guarantee factual neutrality or end-to-end acceleration in our
summarization pipeline. S13 supplies contrary primary analysis that prevents
treating the method's superiority as settled.

### S13 Contrary analysis of TurboQuant and EDEN

Ben-Basat et al., arXiv revision 1, 2026-04-20.
[Paper](https://arxiv.org/abs/2604.18555v1).
Inspected: abstract only.

The DRIVE/EDEN authors analyze the relationship to TurboQuant and report
stronger accuracy for tuned EDEN in their comparisons. This is a primary
counterclaim, not an independent resolution of the dispute. It motivates
recipe-level comparisons and restrained quality claims. This review did not
replicate either paper or audit the complete theoretical argument.

### S14 SummN

Zhang et al., ACL 2022.
[Published paper](https://aclanthology.org/2022.acl-long.112/).
Inspected: publisher abstract.

A multistage summarization framework for input beyond a model's normal context.
Supports treating chunking and reduction as application-design variables.
Different backbone/task results do not establish the best chunk size or merge
fan-in for Qwen/GovReport under a fixed GPU budget.

### S15 LLM×MapReduce

Zhou et al., ACL 2025.
[Published paper](https://aclanthology.org/2025.acl-long.1341/).
Inspected: publisher abstract and inter-chunk dependency/conflict motivation.

Uses chunk reading and aggregation, with protocols addressing information lost
at chunk boundaries. This is relevant prior work for a quality-versus-throughput
frontier. Adopting its information protocol would change prompts/work, so it is
not a controlled scheduler-only treatment.

### S16 Quantization tradeoffs

Kurtic et al., ACL 2025.
[Published paper](https://aclanthology.org/2025.acl-long.1304/).
Inspected: publisher abstract and study scope.

Studies accuracy/performance tradeoffs for the Llama-3.1 family and different
quantization configurations. Supports keeping quality, numerical recipe, and
deployment behavior distinct. It is not Qwen1.5B or RTX 3070 evidence.

### S17 Long-context quantization

Mekala et al., EMNLP 2025.
[Published paper](https://aclanthology.org/2025.emnlp-main.479/).
Inspected: publisher abstract and model/task scope.

Compares five methods across five 7B–72B models and long-input tasks, showing
method/model/task dependence. Its contexts of at least 64K tokens differ from
our 2K source chunks and bounded merges. It is contrary evidence to universal
quality claims, not a forecast of our losses.

## Official documentation and model evidence

### S18 Transformers optimization

Hugging Face, version **4.51.3**.
[Optimization guide](https://huggingface.co/docs/transformers/v4.51.3/llm_optims).
Inspected: static cache/compilation, prompt lookup, and attention sections.

Describes shape-dependent compilation, setup costs, prompt-derived speculative
candidates, and attention implementations. Documentation establishes intended
mechanisms, not independently measured project performance. It was read for
theory; no documented API was tested against the installed environment. Current
release behavior is outside the review's compatibility scope.

### S19 PyTorch transfers

PyTorch, unversioned tutorial accessed 2026-10-31.
[Pinned memory and nonblocking transfers](https://docs.pytorch.org/tutorials/intermediate/pinmem_nonblock.html).
Inspected: transfer conditions and discussion of synchronous pinning costs.

Useful overlap needs an appropriate data/stream arrangement; merely using
`non_blocking` does not establish overlap. The tutorial also gives conditions
where explicit pinning costs more. Supports bounded producer/consumer design
and contrary outcomes, not a speed estimate or version recommendation.

### S20 CUDA graphs

PyTorch author article, originally 2021-10-26, page updated 2024-11-15.
[CUDA graphs](https://pytorch.org/blog/accelerating-pytorch-with-cuda-graphs/).
Inspected: launch-overhead motivation and graph replay description.

Describes reducing CPU launch overhead by replaying captured work. Its examples
are not matched Qwen1.5B generation measurements. Graph memory, shape choices,
and setup must be accounted for separately from steady-state throughput.

### S21 Spark scheduling

Apache Spark **4.0.1**.
[Job scheduling](https://spark.apache.org/docs/4.0.1/job-scheduling.html).
Inspected: application resource allocation and scheduling overview; combined
with the local [proposal](../../docs/proposal/proposal.md) for our task semantics.

Distinguish application allocation, partition-task dispatch, and the inference
engine's token-level queue. Native dispatch is already part of the project's
baseline. A custom worker-pull comparator must therefore include tuned native
partitioning. No Spark endpoint was accessed.

### S22 Qwen architecture

Qwen's public model repository, accessed 2026-10-31.
[Configuration](https://huggingface.co/Qwen/Qwen2.5-1.5B-Instruct/blame/main/config.json).
Inspected: configuration fields, including 28 layers, hidden size 1,536,
12 attention heads, two KV heads, and disabled sliding-window attention.

These values support the stated symbolic KV-payload arithmetic. The browser
could not retrieve the exact project-revision configuration, so `main` was
inspected instead. The register does not certify equality to the frozen file,
actual weight storage, allocator behavior, or peak GPU memory. This limitation
does not affect the qualitative ranking.

### S23 Qwen speed benchmark

Qwen **v2.5** documentation.
[Benchmark](https://qwen.readthedocs.io/en/v2.5/benchmark/speed_benchmark.html).
Inspected: environment/notes and 1.5B Transformers/vLLM tables.

Uses A100 80GB, batch one, 2,048 generated tokens, and historical library
versions. The 6,144-input Transformers rows report 40.88 tokens/s for BF16,
43.96 for GPTQ-INT4, and 32.30 for AWQ, despite lower quantized-memory values.
This is a compact counterexample to equating weight compression with faster
generation. These are published model-generation rates, not our documents/s.
The numbers above are a small attributed extract, not new measurements.

### S24 DistServe

Zhong et al., OSDI 2024; arXiv revision 3, 2024-06-06.
[Paper](https://arxiv.org/abs/2401.09670v3).
Inspected: abstract and latency/goodput objective.

Separates prefill and decoding across GPUs and accounts for communication in
placement. Its serving objective concerns TTFT and per-output-token latency
constraints. It does not imply a benefit for an offline three-replica job;
S05 provides a directly relevant offline counterexample. No inter-host KV
transfer cost was measured or assumed for our cluster.

### S25 GPTQ, AWQ, and NF4

This grouped entry contains three primary method papers, designated S25–S27
when cited together. Inspected: abstracts and method summaries.

- **S25:** Frantar et al., ICLR 2023,
  [GPTQ, arXiv revision 2](https://arxiv.org/abs/2210.17323v2).
  Uses approximate second-order information for calibrated weight quantization.
  Its large-model speed results do not establish our inference rate.
- **S26:** Lin et al., MLSys 2024,
  [AWQ, arXiv revision 6](https://arxiv.org/abs/2306.00978v6), dated 2026-04-25.
  Uses offline activation statistics and channel scaling for weight quantization;
  TinyChat also changes kernels/packing. Algorithm and runtime effects differ.
- **S27:** Dettmers et al., NeurIPS 2023,
  [QLoRA, arXiv revision 1](https://arxiv.org/abs/2305.14314v1).
  Introduces NF4 alongside a fine-tuning system. Training-memory results and
  normal-weight codebook arguments do not establish our inference-speed ranking.

## Local evidence and its scope

- [Consolidated proposal](../../docs/proposal/proposal.md): authoritative research
  questions, controls, retained settings, and historical evidence boundaries.
- [Tensor batching](../../docs/guides/tensor-batching.md): exact window, padding,
  EOS, and scalar-merge behavior used to motivate readiness hypotheses.
- [Independent chunks](../../docs/guides/independent-chunks.md): existing stage
  barrier/regroup behavior, a necessary comparator for hybrid designs.
- [Cluster description](../../docs/cluster.md): documented three-device pool;
  no claim about present availability, current topology, or software health.
- [Root TODO](../../TODO.md): records the deferred multi-method quantization work
  and existing optional-extension gates; nothing was restored by this review.

These documents were read locally. Historical capacity evidence and the first
scalar repetition do not establish the effect of any newly proposed treatment.
