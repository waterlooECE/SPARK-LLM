# Features

| ID | Feature | Link |
|---|---|---|
| 1 | Load the arXiv dataset CSVs (`id`, `content`, `ref_summary`); `small.csv` (16 docs) for dev, `large.csv` (6,440 docs, the HF test split) for evaluation | [ccdv/arxiv-summarization](https://huggingface.co/datasets/ccdv/arxiv-summarization) |
| 2 | Build low / moderate / high document-length-variability subsets from the real corpus, keeping doc count and total tokens roughly matched | [Proposal §4.1](proposal/proposal.md) |
| 3 | Tokenize text with the provided BPE tokenizer (`encode_sentence()`, `vocab.json` + `merges.txt`) | [HF Tokenizers](https://huggingface.co/docs/tokenizers/) |
| 4 | Split each article into sentence-aware chunks of at most 512 tokens | [Assignment Spark.pdf](../requirements/Assignment%20Spark.pdf) |
| 5 | Write chunk output as `article_id`, `chunk_id` (zero-indexed), `token_ids` (space-delimited) | [Assignment Spark.pdf](../requirements/Assignment%20Spark.pdf) |
| 6 | Partitioning policy A: shuffle documents with a fixed seed, then give each Spark partition an equal document count (baseline) | [RDD.partitionBy](https://spark.apache.org/docs/latest/api/python/reference/api/pyspark.RDD.partitionBy.html) |
| 7 | Partitioning policy B: token-balanced partitions (sort longest→shortest, assign to lightest partition) | [Proposal §4.3](proposal/proposal.md) |
| 8 | Configurable partition count `K` independent of GPU worker count `p` (e.g. `K = p` vs `K = 4p`) | [DataFrame.repartition](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.repartition.html) |
| 9 | Toggle between document-level and independent chunk-level scheduling; chunk summaries are regrouped by document before merging, and the shuffle/regroup cost counts toward runtime | [RDD.mapPartitions](https://spark.apache.org/docs/latest/api/python/reference/api/pyspark.RDD.mapPartitions.html) |
| 10 | Summarize chunks with `SmolLM3-3B`, one persistent model replica per GPU worker | [HuggingFaceTB/SmolLM3-3B](https://huggingface.co/HuggingFaceTB/SmolLM3-3B) |
| 11 | Merge chunk summaries in document order into a final summary (≤100 tokens), multi-step if they don't fit one call | [Proposal §4.2](proposal/proposal.md) |
| 12 | Run across multiple GPU servers as a Spark cluster (needed for `p > 1`; the assignment setup is single-GPU only) | [Spark Standalone](https://spark.apache.org/docs/latest/spark-standalone.html) |
| 13 | Record end-to-end, LLM-stage, and per-task runtimes (median / max / p95, max÷median ratio) | [Spark Monitoring](https://spark.apache.org/docs/latest/monitoring.html) |
| 14 | Record per-worker busy / idle timelines | [Spark Monitoring](https://spark.apache.org/docs/latest/monitoring.html) |
| 15 | Count source tokens, model-input tokens, generated tokens, chunks, and merge calls | [Proposal §6](proposal/proposal.md) |
| 16 | Measure partitioning overhead: token counting, sorting, assignment, data movement | [Proposal §5.3](proposal/proposal.md) |
| 17 | Sample GPU utilization on the AMD RX 7900 XTX servers | [AMD SMI](https://rocm.docs.amd.com/projects/amdsmi/en/latest/) |
| 18 | Score summaries with ROUGE-1 against `ref_summary` (output `id`, `rouge1`) | [ROUGE (Lin, 2004)](https://aclanthology.org/W04-1013/) |
| 19 | Strong scaling: same documents, same `K` and same document-to-partition assignment, vary only `p` (with `K ≥` max `p`); report speedup `T(1)/T(p)` and efficiency `S(p)/p` | [Proposal §4.4](proposal/proposal.md) |
| 20 | Run config that pins model, tokenizer, precision, prompts, chunk size, output limit, batching policy, cache policy, and seeds; save configs and results for reproduction | [Proposal §4.2](proposal/proposal.md) |
| 21 | Completeness check: every document and chunk is processed exactly once, and no input is silently truncated | [Proposal §8](proposal/proposal.md) |
| 22 | Pilot feasibility checks: chunks fit the context window, the model fits in 24 GB of GPU memory, and chunk summaries fit the merge step | [Proposal §4.2](proposal/proposal.md) |
| 23 | Per-run workload stats: document count, total source tokens, document-length CV, and maximum document length | [Proposal §4.1](proposal/proposal.md) |
| 24 | Control run: repeat policy A vs. B on the original, unmodified documents | [Proposal §4.1](proposal/proposal.md) |
| 25 | Benchmark runner: at least 3 repetitions per configuration in randomized order, reporting run-to-run variation | [Proposal §4.4](proposal/proposal.md) |
| 26 | Workload-size sweep (fixed `p`, `K`, and length distribution) to find where token balancing saves more than it costs | [Proposal §5.3](proposal/proposal.md) |
| 27 | Weak scaling: grow document count and tokens in proportion to `p`, keep `K/p` constant, and report weak-scaling efficiency | [Proposal §5.4](proposal/proposal.md) |
| 28 | Spark overhead breakdown: scheduling, serialization, shuffle, and model-initialization time | [Spark Tuning](https://spark.apache.org/docs/latest/tuning.html) |
| 29 | Throughput: documents per second and source tokens per second | [Proposal §6](proposal/proposal.md) |
| 30 | (Optional) Estimated-compute partitioning that uses a cost model from pilot runs (tokens, expected output, chunk and call counts) | [Proposal §9](proposal/proposal.md) |
