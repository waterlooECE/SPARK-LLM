# Features

Terms used below: large language model (LLM), graphics processing unit (GPU), 16-bit floating-point (FP16), coefficient of variation (CV), and 95th percentile (p95).

| ID | Feature | Link |
|---|---|---|
| 1 | Load the pinned GovReport `plain_text` dataset and use the training split as the workload pool | [GovReport](https://huggingface.co/datasets/launch/gov_report) |
| 2 | Build low / moderate / high document-length-variability subsets from the real corpus, keeping document count and total source-token volume approximately matched | [Proposal §4.1](docs/proposal/proposal.md) |
| 3 | Tokenize source text with the tokenizer from the same pinned `Qwen/Qwen2.5-1.5B-Instruct` revision used for inference | [Qwen2.5-1.5B-Instruct](https://huggingface.co/Qwen/Qwen2.5-1.5B-Instruct) |
| 4 | Split each document into 2,048-source-token chunks; the final chunk may be shorter | [Proposal §4.2](docs/proposal/proposal.md) |
| 5 | Preserve the source document ID and chunk order so chunk summaries can be regrouped and merged in the original document order | [Proposal §5.2](docs/proposal/proposal.md) |
| 6 | Partitioning policy A: shuffle documents with a fixed seed, then give each Spark partition an equal document count (baseline) | [RDD.partitionBy](https://spark.apache.org/docs/latest/api/python/reference/api/pyspark.RDD.partitionBy.html) |
| 7 | Partitioning policy B: token-balanced partitions (sort longest → shortest, assign to the lightest partition) | [Proposal §4.3](docs/proposal/proposal.md) |
| 8 | Configurable partition count `K` independent of GPU worker count `p` (e.g. `K = p` vs `K = 4p`) | [DataFrame.repartition](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.repartition.html) |
| 9 | Toggle between document-level and independent chunk-level scheduling; chunk summaries are regrouped by document before merging, and the shuffle/regroup cost counts toward runtime | [Proposal §5.2](docs/proposal/proposal.md) |
| 10 | Summarize chunks with `Qwen/Qwen2.5-1.5B-Instruct` in FP16, with one persistent model replica per GPU worker | [Qwen2.5-1.5B-Instruct](https://huggingface.co/Qwen/Qwen2.5-1.5B-Instruct) |
| 11 | Merge chunk summaries in document order using the same summarization procedure and a maximum generation limit of 256 tokens per call; use the fixed multi-step merge rule when one call is insufficient | [Proposal §4.2](docs/proposal/proposal.md) |
| 12 | Run across multiple GPU servers as a Spark cluster for experiments with `p > 1` | [Spark Standalone](https://spark.apache.org/docs/latest/spark-standalone.html) |
| 13 | Record end-to-end, LLM-stage, and per-task runtimes (median / max / max÷median; p95 when enough tasks are available) | [Proposal §6](docs/proposal/proposal.md) |
| 14 | Record per-worker busy / idle timelines | [Proposal §6](docs/proposal/proposal.md) |
| 15 | Count source tokens, model-input tokens, generated tokens, chunks, and merge calls | [Proposal §6](docs/proposal/proposal.md) |
| 16 | Measure token-aware partitioning overhead: token-count preparation, sorting, assignment, and repartitioning/data movement, separating shared work from balancing-specific overhead | [Proposal §5.3](docs/proposal/proposal.md) |
| 17 | Sample GPU utilization on the NVIDIA RTX 3070 workers | [Pilot validation](docs/proposal/feasibility-check/spark-gpu-llm-validation.md) |
| 18 | Strong scaling: same documents, same `K`, and same document-to-partition assignment; vary only `p` (with `K ≥` max `p`); report speedup `T(1)/T(p)` and efficiency `S(p)/p` | [Proposal §4.4](docs/proposal/proposal.md) |
| 19 | Save a reproducible run configuration and results, including code commit, dataset/workload version, model/tokenizer revision, precision, prompts, chunk/merge settings, output limit, batching/cache policy, seeds, partitioning policy, `K`, `p`, scheduling mode, and worker/hardware identifiers | [Proposal §4.2](docs/proposal/proposal.md) |
| 20 | Completeness validation: every expected document and chunk is processed exactly once, every final document summary is produced, and no LLM input is silently truncated | [Proposal §8](docs/proposal/proposal.md) |
| 21 | Use the validated pilot configuration: 2,048-token source chunks, `Qwen/Qwen2.5-1.5B-Instruct` on RTX 3070 8 GiB GPUs, and the fixed multi-step merge design | [Pilot summary](docs/proposal/feasibility-check/feasibility-pilot-summary.md) |
| 22 | Per-run workload stats: workload manifest/version, document count, total source tokens, document-length CV, maximum document length, and GAO/CRS composition | [Proposal §4.1](docs/proposal/proposal.md) |
| 23 | Benchmark runner: at least 3 repetitions per configuration in randomized order, reporting run-to-run variation | [Proposal §4.4](docs/proposal/proposal.md) |
| 24 | Workload-size sweep (fixed `p`, `K`, and length distribution) to find where token balancing saves more time than it costs | [Proposal §5.3](docs/proposal/proposal.md) |
| 25 | Weak scaling: grow document count and total source-token volume in proportion to `p`, keep `K/p` approximately constant, and evaluate whether runtime remains approximately constant | [Proposal §5.4](docs/proposal/proposal.md) |
| 26 | Spark overhead breakdown: scheduling, serialization, shuffle, and model-initialization time | [Proposal §6](docs/proposal/proposal.md) |
| 27 | Throughput: documents per second and source tokens per second | [Proposal §6](docs/proposal/proposal.md) |
| 28 | (Optional) Estimated-compute partitioning using a pre-run cost model derived from separate pilot/training observations; do not use timing or outputs from the evaluation run being partitioned | [Proposal §9](docs/proposal/proposal.md) |
| 29 | Main experiment matrix: compare low / moderate / high document-length variability under equal document-count and token-balanced partitioning across the available GPU worker counts, using repeated randomized runs | [Proposal §4](docs/proposal/proposal.md) |
| 30 | Partition-granularity experiment: at fixed `p`, compare `K = p` with a fixed `K > p` configuration for both partitioning policies | [Proposal §5.1](docs/proposal/proposal.md) |
