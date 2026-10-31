# Search record and review boundary

Date: **2026-10-31**, America/Toronto. Purpose: identify theoretical extensions
that strengthen the Spark/GovReport/Qwen study and could improve completed
documents per allocated GPU-hour within the documented three 8 GiB GPU pool.
This is a focused review, not a systematic review or an exhaustive novelty search.

## Local context inspected

Read the repository instructions, code-style/development guides, README,
consolidated proposal, cluster description, architecture, experiment overview,
tensor-batching and independent-chunk semantics, historical capacity note,
report results narrative, root TODO, and the quantization notes present at the
start of the review. Those notes were subsequently deferred outside the working
tree by concurrent work; this review uses self-contained primary references.
Inspected the working tree before editing. No campaign source,
configuration, manifest, or result was changed.

## Search families and representative queries

| Family | Queries used or followed through primary references | Retained sources |
|---|---|---|
| Continuous batching and cache allocation | `Orca distributed serving transformer generative models iteration level scheduling OSDI 2022`; `vLLM PagedAttention memory management SOSP 2023 paper` | S01–S02 |
| Prefill/decode interaction | `Sarathi Serve chunked prefills throughput latency OSDI 2024`; `DistServe disaggregating prefill decoding OSDI 2024` | S03, S24 |
| Application dependencies and prefix reuse | `SGLang efficient execution structured language model programs RadixAttention paper`; proposal's Parrot citation | S04, S08 |
| Offline inference and recent work | `BlendServe Optimizing Offline Inference Resource Aware Batching ASPLOS 2026 paper`; `"BlendServe" arxiv`; `"BatchGen" "OSDI" 2026 LLM` | S05–S06 |
| Length prediction | `S3 Increasing GPU Utilization during Generative Inference Higher Throughput 2023 paper` | S07 |
| Speculation | `speculative decoding Leviathan Kalman Matias ICML 2023 exact sampling`; `prompt lookup decoding summarization ngram Hugging Face assisted generation` | S10, S18 |
| Cache compression and contrary evidence | `KIVI tuning free asymmetric 2bit quantization KV cache ICML 2024`; `"TurboQuant" arxiv 2026`; followed the DRIVE/EDEN note | S11–S13 |
| Attention, compilation, host overlap | `FlashAttention IO aware exact attention NeurIPS 2022 paper`; official Transformers/PyTorch documentation | S09, S18–S20 |
| Application and compression context | Followed the proposal's SummN, LLM×MapReduce, Qwen, and quantization citations; opened the GPTQ/AWQ/QLoRA papers | S14–S17, S22–S23, S25–S27 |

Search results included secondary summaries, news, social posts, and unofficial
implementations. They were not used as technical evidence. Relevant leads were
followed to primary papers or official pages. The
[source register](sources.md) records inspection depth and version for each
retained source; many entries are abstract-level leads rather than full reviews.

## Source access and transfer limitations

The exact project-revision Qwen configuration could not be retrieved through
the browser. The public `main` configuration was used only for explicitly
qualified theoretical payload arithmetic. A guessed DistServe publisher path
returned 404; the paper's accessible arXiv revision supplies that reference.
The BlendServe DOI page returned 403 on a direct fetch; its accessible arXiv
full text includes the publication metadata. No access failure was worked
around through any ecetesla host.

The recent-work search includes ASPLOS 2026 BlendServe and OSDI 2026 BatchGen.
Some BlendServe evidence is simulated; BatchGen's testbed and MoE workloads are
far larger than this project's. The review does not substitute those results
for small-GPU measurements. No support/version matrix, installation attempt,
model download, benchmark, trace replay, or local/remote inference was run.

The bounded unresolved question is how placement, readiness, and inference
batching interact for fixed-coverage recursive summarization on a small Spark
replica pool. Failure to find an exact matched comparison in this search is not
evidence that none exists. Ranking and effort judgments are the assessment's
reasoned recommendations, not claims made by the cited authors.
