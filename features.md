# Features

Synchronized with the [SPARK-LLM GitHub issues](https://github.com/ZifanSi/SPARK-LLM/issues) on October 9, 2026.

Terms used below: large language model (LLM), graphics processing unit (GPU), 16-bit floating-point (FP16), coefficient of variation (CV), and 95th percentile (p95).

| ID | Feature | Issue | Status | Reference |
|---:|---|---|---|---|
| 1 | Load the pinned GovReport `plain_text` dataset and use the training split as the workload pool | [#8](https://github.com/ZifanSi/SPARK-LLM/issues/8) | Open | [GovReport](https://huggingface.co/datasets/launch/gov_report) |
| 2 | Build low / moderate / high document-length-variability subsets from the real corpus, keeping document count and total source-token volume approximately matched | [#9](https://github.com/ZifanSi/SPARK-LLM/issues/9) | Open | [Proposal §4.1](docs/proposal/proposal.md) |
| 3 | Tokenize source text with the tokenizer from the same pinned `Qwen/Qwen2.5-1.5B-Instruct` revision used for inference | [#10](https://github.com/ZifanSi/SPARK-LLM/issues/10) | Open | [Qwen2.5-1.5B-Instruct](https://huggingface.co/Qwen/Qwen2.5-1.5B-Instruct) |
| 4 | Split each document into 2,048-source-token chunks; the final chunk may be shorter | [#11](https://github.com/ZifanSi/SPARK-LLM/issues/11) | Open | [Proposal §4.2](docs/proposal/proposal.md) |
| 5 | Preserve the source document ID and chunk order so chunk summaries can be regrouped and merged in the original document order | [#12](https://github.com/ZifanSi/SPARK-LLM/issues/12) | Open | [Proposal §5.2](docs/proposal/proposal.md) |
| 6 | Partitioning policy A: shuffle documents with a fixed seed, then give each Spark partition an equal document count (baseline) | [#13](https://github.com/ZifanSi/SPARK-LLM/issues/13) | Open | [RDD.partitionBy](https://spark.apache.org/docs/latest/api/python/reference/api/pyspark.RDD.partitionBy.html) |
| 7 | Partitioning policy B: token-balanced partitions (sort longest → shortest, assign to the lightest partition) | [#14](https://github.com/ZifanSi/SPARK-LLM/issues/14) | Open | [Proposal §4.3](docs/proposal/proposal.md) |
| 8 | Configurable partition count `K` independent of GPU worker count `p` (e.g. `K = p` vs. `K = 4p`) | [#15](https://github.com/ZifanSi/SPARK-LLM/issues/15) | Open | [DataFrame.repartition](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.repartition.html) |
| 9 | Toggle between document-level and independent chunk-level scheduling; chunk summaries are regrouped by document before merging, and the shuffle/regroup cost counts toward runtime | [#16](https://github.com/ZifanSi/SPARK-LLM/issues/16) | Open | [Proposal §5.2](docs/proposal/proposal.md) |
| 10 | Summarize chunks with `Qwen/Qwen2.5-1.5B-Instruct` in FP16, with one persistent model replica per GPU worker | [#17](https://github.com/ZifanSi/SPARK-LLM/issues/17) | Open | [Qwen2.5-1.5B-Instruct](https://huggingface.co/Qwen/Qwen2.5-1.5B-Instruct) |
| 11 | Merge chunk summaries in document order using the same summarization procedure and a maximum generation limit of 256 tokens per call; use the fixed multi-step merge rule when one call is insufficient | [#18](https://github.com/ZifanSi/SPARK-LLM/issues/18) | Open | [Proposal §4.2](docs/proposal/proposal.md) |
| 12 | Run across multiple GPU servers as a Spark cluster for experiments with `p > 1` | [#19](https://github.com/ZifanSi/SPARK-LLM/issues/19) | Closed | [Spark Standalone](https://spark.apache.org/docs/latest/spark-standalone.html) |
| 13 | Record end-to-end, LLM-stage, and per-task runtimes (median / max / max÷median; p95 when enough tasks are available) | [#20](https://github.com/ZifanSi/SPARK-LLM/issues/20) | Open | [Proposal §6](docs/proposal/proposal.md) |
| 14 | Record per-worker busy / idle timelines | [#21](https://github.com/ZifanSi/SPARK-LLM/issues/21) | Open | [Proposal §6](docs/proposal/proposal.md) |
| 15 | Count source tokens, model-input tokens, generated tokens, chunks, and merge calls | [#22](https://github.com/ZifanSi/SPARK-LLM/issues/22) | Open | [Proposal §6](docs/proposal/proposal.md) |
| 16 | Measure partitioning overhead: token counting, sorting, assignment, and data movement | [#23](https://github.com/ZifanSi/SPARK-LLM/issues/23) | Open | [Proposal §5.3](docs/proposal/proposal.md) |
| 17 | Sample GPU utilization on the NVIDIA RTX 3070 workers | [#24](https://github.com/ZifanSi/SPARK-LLM/issues/24) | Open | [Pilot validation](docs/proposal/feasibility-check/spark-gpu-llm-validation.md) |
| 18 | Strong scaling: same documents, same `K`, and same document-to-partition assignment; vary only `p` (with `K ≥` max `p`); report speedup `T(1)/T(p)` and efficiency `S(p)/p` | [#26](https://github.com/ZifanSi/SPARK-LLM/issues/26) | Open | [Proposal §4.4](docs/proposal/proposal.md) |
| 19 | Run config that pins model, tokenizer, precision, prompts, chunk size, output limit, batching policy, cache policy, and seeds; save configs and results for reproduction | [#27](https://github.com/ZifanSi/SPARK-LLM/issues/27) | Open | [Proposal §4.2](docs/proposal/proposal.md) |
| 20 | Completeness check: every document and chunk is processed exactly once, and no input is silently truncated | [#28](https://github.com/ZifanSi/SPARK-LLM/issues/28) | Open | [Proposal §8](docs/proposal/proposal.md) |
| 21 | Use the validated pilot configuration: 2,048-token source chunks, `Qwen/Qwen2.5-1.5B-Instruct` on RTX 3070 8 GiB GPUs, and the fixed multi-step merge design | [#29](https://github.com/ZifanSi/SPARK-LLM/issues/29) | Closed | [Pilot summary](docs/proposal/feasibility-check/feasibility-pilot-summary.md) |
| 22 | Per-run workload stats: document count, total source tokens, document-length CV, and maximum document length | [#30](https://github.com/ZifanSi/SPARK-LLM/issues/30) | Open | [Proposal §4.1](docs/proposal/proposal.md) |
| 23 | Benchmark runner: at least 3 repetitions per configuration in randomized order, reporting run-to-run variation | [#32](https://github.com/ZifanSi/SPARK-LLM/issues/32) | Open | [Proposal §4.4](docs/proposal/proposal.md) |
| 24 | Workload-size sweep (fixed `p`, `K`, and length distribution) to find where token balancing saves more time than it costs | [#33](https://github.com/ZifanSi/SPARK-LLM/issues/33) | Open | [Proposal §5.3](docs/proposal/proposal.md) |
| 25 | Weak scaling: grow document count and total source-token volume in proportion to `p`, keep `K/p` approximately constant, and evaluate whether runtime remains approximately constant | [#34](https://github.com/ZifanSi/SPARK-LLM/issues/34) | Open | [Proposal §5.4](docs/proposal/proposal.md) |
| 26 | Spark overhead breakdown: scheduling, serialization, shuffle, and model-initialization time | [#35](https://github.com/ZifanSi/SPARK-LLM/issues/35) | Open | [Proposal §6](docs/proposal/proposal.md) |
| 27 | Throughput: documents per second and source tokens per second | [#36](https://github.com/ZifanSi/SPARK-LLM/issues/36) | Open | [Proposal §6](docs/proposal/proposal.md) |
| 28 | (Optional) Estimated-compute partitioning that uses a cost model from pilot runs (source tokens, expected generated-token work, chunk counts, and LLM-call counts) | [#37](https://github.com/ZifanSi/SPARK-LLM/issues/37) | Open | [Proposal §9](docs/proposal/proposal.md) |

## Related project issues

These issues coordinate work spanning multiple features.

| Area | Issue | Status |
|---|---|---|
| Pipeline implementation | [#3](https://github.com/ZifanSi/SPARK-LLM/issues/3) | Open |
| Measurement and correctness instrumentation | [#4](https://github.com/ZifanSi/SPARK-LLM/issues/4) | Open |
| Core experiments | [#5](https://github.com/ZifanSi/SPARK-LLM/issues/5) | Open |
| Supporting experiments | [#6](https://github.com/ZifanSi/SPARK-LLM/issues/6) | Open |
| Analysis | [#7](https://github.com/ZifanSi/SPARK-LLM/issues/7) | Open |
| Main partitioning and document-length-heterogeneity experiments | [#46](https://github.com/ZifanSi/SPARK-LLM/issues/46) | Open |
| Partition-granularity experiment (`K = p` vs. `K > p`) | [#47](https://github.com/ZifanSi/SPARK-LLM/issues/47) | Open |
| Analyze results and prepare report figures/tables | [#48](https://github.com/ZifanSi/SPARK-LLM/issues/48) | Open |
| Connect pipeline stages and add end-to-end validation | [#51](https://github.com/ZifanSi/SPARK-LLM/issues/51) | Open |

Historical issues [#25](https://github.com/ZifanSi/SPARK-LLM/issues/25) and [#31](https://github.com/ZifanSi/SPARK-LLM/issues/31) are closed and are not part of the current `F1`–`F28` mapping.
