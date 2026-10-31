# Document-Length Heterogeneity, Spark Load Balancing, and GPU Batching in Distributed LLM Summarization

**Course:** ECE 750 T39 — Scalable Computer System Design  
**Project:** Spark-LLM  
**Proposal date:** October 26, 2026  
**Team:** Igor Tiapkin, Zifan Si, Muhammad Masood ur Rehman, Seamus Munkholm, Guneet Matharu, and Syed Ikram  
**Final report:** December 11, 2026  
**Status:** Revised expanded proposal; preserves the original Spark load-balancing study and adds a controlled GPU-batching interaction, critical-path instrumentation, and selected evidence-driven extensions

## 1. Problem and motivation

We will investigate how to distribute and execute long-document summarization workloads efficiently across a small cluster of graphics processing units (GPUs) using Apache Spark and a large language model (LLM).

Documents differ greatly in source length. Longer reports typically generate more fixed-size chunks, LLM calls, and potentially more merge work. Giving each Spark partition an equal number of documents can therefore create unequal processing times. Balancing partitions by source-token count may help, but this estimate ignores generated-token lengths, the number and dependencies of merge calls, and differences in actual inference execution time. A calibrated estimate of chunk and merge computation could provide a stronger placement signal, but it is worth adding only if it predicts costs or assignments meaningfully differently from source-token totals. Moreover, Spark already schedules available partition tasks dynamically, so sufficiently small partitions may reduce stragglers without a new scheduling mechanism.

**GPU-local batching introduces another factor.** Combining multiple independent chunk requests in one tensor batch can improve throughput, but padding, sequences reaching end-of-sequence (EOS) at different times, memory limits, and insufficient ready requests can reduce its benefit. Partitioning also determines which requests are available together on a worker. Thus, a partitioning strategy that performs well at batch size one may not remain the best strategy when batches are larger. Even when worker loads appear balanced, a late chunk or a sequence of dependent merges may determine the final job completion time; stage timing alone cannot identify this dependency-driven tail.

Prior work establishes skew mitigation, task-granularity trade-offs, LLM batching, memory constraints, and dependency-aware processing [1–8]. We are not proposing a new algorithm. Our contribution is a **controlled, end-to-end empirical study of when Spark partitioning helps under document-length heterogeneity, whether real GPU batching changes those benefits, and which bottlenecks limit distributed scaling**.

## 2. Objective and research questions

### Research objective

Determine which established work-distribution and GPU-execution configurations improve **completed-document throughput**, end-to-end job time, and allocated GPU-time efficiency, and identify operating conditions in which simpler Spark scheduling performs just as well.

### Main research question

> **How do document-length heterogeneity, Spark work partitioning, and GPU-local batching interact to affect load balance, end-to-end throughput, and scalability in distributed LLM summarization?**

### Specific questions

**RQ1 — Length heterogeneity and load balance.** With comparable document counts and total source-token volumes, how does low, moderate, or high document-length variability affect worker imbalance and the benefit of source-token-balanced partitioning over equal-count partitioning?

**RQ2 — Native Spark scheduling and partition granularity.** How much imbalance can ordinary Spark scheduling remove through smaller partitions, and when does token balancing still justify its planning and movement overhead?

**RQ3 — Scheduling × GPU batching (new central interaction).** How does actual tensor batching change local GPU throughput, achievable batch occupancy, and the relative end-to-end performance of equal-count and token-balanced work distribution? Does partitioning help or hinder the supply of batchable requests?

**RQ4 — Distributed scalability and critical path.** How do representative policies scale from one to three matching GPUs? Which worker, chunk, queue, and merge-dependency events lie on the observed completion-critical chain, and when do preprocessing, partition dispatch, worker tails, regrouping, or dependent merging limit gains from more workers and better local execution?

**Selected question — Compute-aware partitioning.** When separate calibration data show that estimated chunk and merge work predicts document cost better than source tokens, does compute-aware placement improve complete-job performance beyond source-token balancing after including its planning overhead?

**Conditional question — Batch formation and dynamic assignment.** If real batches regularly underfill, can bounded waiting for additional ready requests improve useful throughput? If competitive native Spark configurations retain consequential stragglers, does bounded application-level worker-pull improve completion time enough to offset its coordination overhead? These extensions are **not** prerequisites for the primary study.

A useful result may show that token-aware partitioning ceases to help once Spark partitions are sufficiently small, or that faster batched inference exposes scheduling and merging costs rather than reducing overall job time.

## 3. Experimental system and established foundation

| Component | Fixed initial configuration |
|---|---|
| Application | Complete GovReport document summarization, including preparation, chunk inference, and ordered merging |
| Dataset | GovReport, `launch/gov_report`, `plain_text`; freeze dataset revision and document IDs |
| Model | `Qwen/Qwen2.5-1.5B-Instruct`; pin checkpoint and tokenizer revision |
| Distributed platform | Existing Spark-LLM implementation and Apache Spark standalone |
| **Primary hardware** | **Three RTX 3070 GPUs (8 GiB each)**: `ecetesla1`, `ecetesla2`, `ecetesla4` |
| Model placement | One complete, persistent FP16 model replica per allocated GPU; no model parallelism |
| Source chunks | Consecutive chunks of 2,048 **source** tokens, retaining all source content |
| Generation | Fixed prompts/chat template, deterministic greedy decoding, natural EOS, at most 256 generated tokens per call |
| Summarization structure | Chunk summaries followed by predeclared, ordered, bounded recursive merge steps |
| Inference core | A common pinned backend with **actual fixed tensor batching** via `generate()`; not assumed to be continuous batching |
| Execution budget | Calibrated workloads, bounded queues, controlled CPU preparation, and three paired warm repetitions per principal configuration |

The September 26 feasibility pilot demonstrated real Qwen inference concurrently through Spark on the three RTX 3070 hosts. This **establishes the historical three-GPU foundation**, not a currently running production-ready pipeline. A later inspection on October 23 found a driver/library mismatch on `ecetesla1`, missing prior runtimes or workers on other hosts, and only one registered Spark worker. **Restore and revalidate the previously demonstrated pool before current benchmarks; do not replace the scientific goal with a one-GPU study.**

The existing checkout and recoverable scaffolding do not establish a complete, reproducible persistent chunk-and-merge pipeline. The professor's adjacent starter contains usable fixed tensor batching and hierarchical summarization logic, but needs adaptation for Qwen, stable merge structure, benchmark accounting, and Spark process lifetime. These are implementation tasks, not completed capabilities.

### Architecture

```mermaid
flowchart TD
    A[Fixed GovReport workload manifests] --> B[Read and tokenize documents]
    B --> C[Select Spark document partitioning policy]
    C --> D[Spark schedules partitions across 1 to 3 GPUs]
    D --> E[Per-GPU persistent FP16 model replica]
    E --> F[Form actual batches from ready chunk requests]
    F --> G[Collect ordered chunk summaries]
    G --> H[Execute fixed bounded merge graph]
    H --> I[One complete final summary per document]
    D -.-> J[Partition and worker timing traces]
    F -.-> J
    G -. dependency readiness and queue wait .-> J
    H -. merge ready start end events .-> J
    I -. final completion .-> J
```

**Control boundary:** For the native Spark experiments, we control `K` (the number of partitions), document-to-partition assignments, request-order rules, batch-size limits, and the number of available workers. **Spark decides which worker executes each partition task.** Token-balanced partitions are not the same as static GPU ownership. A future custom worker-pull policy would have a separate, explicitly controlled document-to-GPU ownership mechanism and must not be mislabeled as merely another Spark partitioner.

Track each logical chunk and merge call with a stable ID, predecessor IDs, dependency-ready time, queue-entry and dispatch times, GPU-execution interval, output-availability time, and final-document completion. Keep a driver-observed global job timeline; compare host-local durations without assuming remote clocks are perfectly synchronized. A long-lived model process must not be reloaded for every partition or every merge stage. Verify process IDs, model-load events, GPU identity, and actual destination for each request. Establish a single-GPU-server-per-GPU or a validated executor-reuse strategy, with bounded submissions and no unintended competing model replicas.

## 4. Workload construction and validity controls

### 4.1 Controlled heterogeneity

Construct **low, moderate, and high document-length variability** workloads from unmodified GovReport documents, using the same Qwen tokenizer. As in the original proposal, target approximately matching **document counts, total source-token volume, and GAO/CRS source composition**, while varying document-length coefficient of variation (CV). Match each pair of scheduling policies on **exactly the same document IDs** and preserve seeded ordering.

Report for every manifest: number of documents, source-token total, mean/median/max length, CV, number of chunks, number of merge calls, actual prompt tokens, and generated tokens. Matching source volume does **not** guarantee identical GPU work across different heterogeneity manifests because of chunk rounding, generation lengths, and merging. Measure and discuss those differences; never interpret between-manifest runtime differences as a pure causal effect of CV.

Use a disjoint small calibration set (initially eight reports) to choose feasible batch limits, partitions, evaluation sizes, and any compute-cost estimator. A selected estimator must use only source-available metadata and frozen calibration-derived coefficients, not actual outputs or times from evaluation documents. Start with a pilot-scale **48-document evaluation manifest** where appropriate, but the low/moderate/high matched manifests may require different selection sizes. Freeze all evaluation manifests after calibration and before performance comparisons. Ensure every configuration supplies substantial work to three GPUs; reduce or expand **once** before freezing based on measured execution cost, not favorable outcomes. Also repeat key conclusions on a selected unchanged, naturally distributed GovReport subset, without treating it as independent evidence for all length strata.

### 4.2 Identical useful work

Across *matched* comparisons, hold fixed the model revision, tokenizer, FP16 weights, prompts, source coverage, chunk boundaries, output cap, decoding, merge graph, context budget, and accepted-result conditions. Precompute a deterministic merge topology from source chunk IDs and a conservative **worst-case** prompt and output budget; do not let generated summary lengths silently change the number of downstream merge steps. Validate actual chat-template overhead and longest merge request before benchmarking. No source or intermediate summary may be silently truncated.

A completed run produces exactly one accepted final summary for every input report, with all required chunk and merge calls accounted for. Retain output lengths, EOS/cap-hit rates, completeness failures, retries, and costs. Greedy decoding and a fixed graph do not guarantee identical text across tensor-batch execution; record differences and assess quality rather than treating fewer generated tokens as an unconditional speedup.

### 4.3 Fixed tensor-batching semantics

Let `B_chunk` be the **maximum number of ready, independent chunk requests placed in one tensor `generate()` call**. The primary merge width remains `B_merge=1` to keep merge behavior interpretable. Calibrate a feasible higher width (`B_high`, starting with 2 and testing 4 only if safe) on **all three** GPUs; do not assume a width of 4 or 8 fits an 8 GiB device.

Form batches using a common deterministic ready-queue and timeout/fill rule, with a fixed maximum supply of in-flight document work per partition/worker as appropriate. Permit batching across independent chunks of a document and, where the partition contains several documents, across document IDs. Chunk order is restored before merging. The **same queue, admission bound, timeout, CPU supply, and ready-request selection rule** must be used for both partitioning policies at a given batch treatment. Validate that each policy can actually supply work to the same batching implementation; measure the realized occupancy difference as an outcome rather than hide it.

For decoder-only tensor batches, use verified left padding and attention masks, consistent EOS/pad handling, and pinned attention/backend options. Report achieved per-call batch sizes, padding tokens, inactive slots after EOS, actual new-token totals, failed/OOM calls, and memory high-water marks. A requested batch width is **not** proof of batching. More concurrent Spark tasks or pending client requests are also not proof of continuous GPU batching.

## 5. Work distribution policies

### Policy A — Equal-count Spark partitioning

Shuffle documents using a fixed seed and assign nearly equal document counts to each of `K` partitions, without using document length for placement. Spark schedules these document-containing partitions onto GPU-capable workers. This is the simple baseline.

### Policy B — Source-token-balanced Spark partitioning

Count source tokens, sort reports longest first, and greedily place each report in the partition with the smallest assigned source-token total. Use the same `K`, documents, processing graph, and local batching rules as policy A. Source tokens estimate cost; their counts do not establish equal execution times. Include incremental token-counting/planning/repartitioning costs in the complete-job measurement, taking account of tokenization work both strategies already require.

### Native Spark dynamic dispatch — Competitive baseline, not a separate placement policy

Both A and B benefit from Spark's **existing work-conserving scheduling** of partition tasks. Choose a reasonable fixed primary `K_main` during calibration (candidate: 12 for three GPUs), sufficiently greater than `p` to avoid an artificially weak equal-count baseline. Freeze `K_main` and each document-to-partition manifest across direct comparisons and strong-scaling series.

### Policy C — Estimated-compute-balanced Spark partitioning (selected comparison)

Only if a calibration study demonstrates a useful difference from source-token estimates, compute a **pre-execution document-cost proxy** from predictable work units, e.g. `estimated_cost(d) = n_chunks(d) × calibrated_chunk_cost + n_merges(d) × calibrated_merge_cost`, with stage/length-class refinement only if supported by disjoint calibration data. Both counts must come from the predetermined chunk and merge graph; do not use observed evaluation outputs, durations, or future information. Greedily balance the estimated costs across the same `K` Spark partitions as A and B. Include the incremental estimator/planning cost in end-to-end time. If its allocations are nearly identical to B, record that finding without committing another full matrix.

### Policy D — Bounded document worker-pull, conditional extension

Only after measuring residual worker tails with a well-tuned native Spark baseline, consider keeping unstarted whole documents in a coordinator queue and assigning a new document when a worker has a free document-admission slot. Keep chunks and merging for an admitted document on its owning GPU, and never migrate active requests or KV state. Compare with **explicit static whole-document ownership using the same adapter and admission limits**. Also retain the best native Spark partitioning result as a real-system comparator, while clearly acknowledging any task-graph or orchestration differences. Do not attribute gains to a custom policy if Spark already provides equivalent dynamic dispatch.

## 6. Experimental program

The original three-factor **heterogeneity × Spark policy × GPU count** experiment remains the foundation. The new batching treatment is added in a **targeted interaction study**, not multiplied across every existing experiment.

### Experiment 0 — Restoration, pipeline, correctness, and batching calibration

Revalidate authorized concurrent Qwen inference on all three RTX 3070 workers; restore compatible drivers/runtimes and Spark communication with the relevant administrator or course staff as necessary. Implement or recover reproducible source ingestion, partitioning, chunk inference, merges, persistence, logging, and correctness checks. Test complete documents with `B_chunk=1`, then establish a repeatable `B_high>1` with a persistent process and consistent output handling. Validate the actual higher width and longest allowed merge requests on all three GPUs. Freeze evaluation manifests, `K_main`, ready-queue rules, and batch controls after calibration.

### Experiment 1 — Original controlled length-heterogeneity and Spark-partitioning study (**core**)

Keep `B_chunk=1`, `B_merge=1`, and `K=K_main`. Compare **three matched length-variability workloads × two partitioning policies × `p={1,2,3}` GPUs**, or **18 distinct configurations**. Execute each with three paired randomized repetitions after correctness checks. Preserve source sets and partition membership within each scaling series, vary only active GPU worker count, and measure complete-job time, per-worker idle time, final-worker tail, planning cost, and scaling efficiency.

**Interpretation:** This is a direct extension of the original proposal, not a replacement. The analysis asks whether token balancing adds value beyond native Spark scheduling and how its value changes with document-length variation and GPU count.

### Experiment 2 — GPU batching × Spark-partitioning interaction (**new core**)

With **all three GPUs** and the **same `K_main`**, select the **low- and high-variability** matched workloads from Experiment 1. Compare:

| Spark partitioning | `B_chunk=1` | `B_chunk=B_high`, validated `>1` |
|---|---|---|
| Equal-count (A) | A1 | A2 |
| Token-balanced (B) | B1 | B2 |

Run this **2 heterogeneity levels × 2 policies × 2 batching levels** matrix. The four batch-one cells already belong to Experiment 1 at `p=3`, so this adds **only four new configurations**. Moderate variability remains in the original experiment; do not claim a full three-way response surface at every worker count.

Measure **interaction** as the change in the token-balanced-versus-equal-count job-time contrast between batch-one and batched execution *on the same documents*. Explain it with actual batch widths, ready-request supply, padding/EOS waste, inference time, memory, worker tails, and merge/dispatch time. If high batching rarely forms a batch larger than one, record the supply limitation and do not claim a GPU batching speedup. Use a selected fixed input/prompt replay only when generated text differences materially obscure performance attribution; natural end-to-end runs remain primary.

### Experiment 3 — Partition-count sensitivity (**original supporting study; high priority**)

On three GPUs, compare `K=p` with `K=K_main` for **both A and B**, on one high-variability manifest; extend to low variability only if results justify it. The `K_main` cells are reused from Experiment 1. This tests whether **more small Spark tasks remove imbalance without token-aware placement**. Use the same local batch treatment for the primary comparison (`B_chunk=1`) so granularity is isolated; an additional high-batch pair is justified only if traces show `K` materially changes batch supply.

Any shift in partition contents, scheduling overhead, batchable request pool, or merge barrier is measured and reported. Never compare a new worker-pull implementation solely against the deliberately coarse `K=p` baseline.

### Experiment 4 — Document-level versus independent-chunk scheduling (**original supporting study**)

At `p=3` and one selected fixed batching setting, compare document-containing Spark partitions against distribution of identical independent source chunks across Spark partitions, followed by ordered regrouping and merging. Use the same corpus, prompts, chunk boundaries, fixed merge graph, and source-order restoration. Include all shuffle, scheduling, regrouping, and final-merge costs.

Where feasible, impose common stage barriers and merge placement to isolate the **distribution-unit effect**. If the natural document-owned path merges locally while the independent-chunk path inserts a global regrouping barrier, call the result an **execution-policy comparison**, not solely a test of load balance. This experiment is not necessary for establishing the main batching interaction.

### Experiment 5 — Balancing overhead and break-even workload size (**original supporting study**)

At three GPUs and a fixed partition count and batching setting, choose **two or three workload sizes from calibration** with comparable length distributions. Compare A and B and include *incremental* token estimation, sorting, greedy assignment, repartitioning, scheduling, and transfer costs in end-to-end runtime. Determine which tested workload sizes, if any, show that savings exceed planning overhead. Do not extrapolate a universal source-token threshold from a few points.

### Experiment 6 — Selected reduced weak scaling (**original supporting study**)

For a selected length-distribution profile and the two native Spark policies, increase both worker count and workload approximately proportionally for `p=1,2,3`, keeping per-worker document/token demand and roughly `K/p` comparable. Compare total time, throughput per allocated GPU, and deviations from an approximately constant completion time. This changes workload size and partition count deliberately, so report it separately from strong scaling. Reuse compatible main runs only when their work and configuration exactly match.

### Experiment 7 — Selected compute-aware balancing (**small, evidence-driven addition**)

First evaluate whether a compute-cost proxy estimated from disjoint calibration documents predicts held-out *document execution work* better than source tokens alone. Check whether A/B/C partition assignments materially differ, without using held-out timings to fit the policy. If useful, compare policy C against A and B on **one high-variability workload**, at `p=3`, the same `K_main`, and **one fixed validated batch setting**. Existing A and B cells are reused. Measure estimated-versus-actual partition demand, final-worker drain, complete-job time, prediction/planning overhead, and whether any speedup survives native Spark task dispatch. If chunk count and predicted merge work are almost proportional to source-token volume, a negative proxy-screen result is sufficient and no new full-job treatment is required.

### Experiment 8 — Conditional adaptive batch formation (**only if measured underfilling occurs**)

Keep `B_chunk=B_high`, the same model, partition policy, `K_main`, three GPUs, document set, ready queue, and in-flight admission capacity. Compare the default **dispatch-when-ready** rule with one calibrated **bounded batch-formation wait** before dispatch. This is fixed tensor batching, not continuous batching. Measure realized batch widths, waiting latency, padding/EOS waste, GPU idle time, memory, and complete-job throughput. Proceed only if traces reveal a substantial lack of ready requests or repeatable underfilled batches; otherwise avoid adding this factor. A speedup must include the intentional waiting cost.

### Experiment 9 — Conditional bounded worker-pull (**evidence-driven extension**)

Proceed only if Experiments 1–3 (and selected compute-aware placement, if tested) reveal a reproducible final-worker tail that persists after reasonable partition sizing and actual inference/batch supply is calibrated. First compare explicit static document ownership with bounded worker-pull **at the same document granularity**, on the high-variability manifest at `p=3` and a fixed batch setting. Add a second batch setting only if the first comparison supports a meaningful interaction question. Record coordinator cost, admission occupancy, assigned document sizes, host identity, actual batch supply, and idle time. If native Spark already matches worker-pull, this negative result is worth reporting; do not develop a more complex scheduler to manufacture a positive result.

**Noncore options:** An NF4 quantization × batch-size comparison, continuous-batching backend, heterogeneous fourth GPU, **chunk-size sensitivity** (which also changes call counts, merge demand, and potentially summary quality), and CPU–GPU preparation overlap are separate possibilities only after the above study is complete. For chunk-size sensitivity, compare a second fixed size only on selected scheduling/batching cells, after validating identical source coverage and output-quality implications. They are **not part of the promised experimental matrix**, and no mixed-hardware access is assumed.

## 7. Bounded experiment budget and priorities

| Priority | Experiments | New configurations, excluding reuse | Purpose |
|---|---|---:|---|
| **Core** | Experiment 1, original 3 × 2 × 3 study | 18 | Establish heterogeneity, native Spark partitioning, strong scaling |
| **Core expansion** | Experiment 2, low/high × A/B × batch treatment on 3 GPUs | 4 | Test the new scheduling × batching interaction |
| **High-priority control** | Experiment 3, `K=p` vs. calibrated `K_main` at high skew | 2 | Rule out artificially coarse native Spark baselines |
| **Selected supporting** | Experiments 4–6 | Calibrate and budget separately | Preserve original scope without full factorial expansion |
| **Selected if useful** | Experiment 7, estimated-compute balancing | One new 3-GPU cell if calibration screening passes | Test whether better cost estimates matter beyond source tokens |
| **Conditional** | Experiment 8, adaptive batch formation | One targeted comparison after underfilling evidence | Test the batch occupancy versus intentional waiting trade-off |
| **Conditional** | Experiment 9, bounded worker-pull | After scheduling-headroom gate | Test genuine adaptive assignment only if native Spark remains insufficient |

**The committed experimental envelope is 22 distinct core configurations (66 warm runs at three repetitions), plus two high-priority partition-granularity configurations (six warm runs).** These counts exclude calibration, initial correctness checks, quality work, selected cold runs, confirmation repeats, and optional Experiments 4–9. They are not a runtime or GPU-hour prediction. If full-job durations make the envelope impractical, freeze a smaller matched evaluation manifest **before primary runs**, or predeclare selected key scaling comparisons, rather than silently changing the workload after observing results. Keep the three-GPU comparison central.

For each proposed group, measure at least one complete-job calibration run, estimate `sum(p × T)` GPU-time plus startup, reruns, and overhead, then reserve time for analysis. A historical single-chunk inference time is not a reliable complete-job runtime estimate. Supporting experiments can be allocated among team members but must share one versioned source/measurement pipeline.

## 8. Measurements and statistical methodology

| Measure | Question answered |
|---|---|
| **Complete-job wall time** | Primary metric: from raw local corpus read/preparation through final written summaries and completeness check; report cold initialization separately |
| **Completed documents/second** | Does the configuration increase useful end-to-end throughput? |
| **Documents per allocated GPU-hour** | Is increased throughput worth allocated GPUs, including idle GPUs? `3600N/(pT)` |
| **Worker busy/idle timelines and final drain** | Is imbalance the limiting mechanism? |
| **Spark task durations and max/median ratio** | Are a few partitions dominating? Report tails with suitable task counts |
| **Actual batch widths, filled/partial calls, padding/EOS-inactive tokens** | Did GPU-local batching actually occur, and at what cost? |
| **Stage-specific time and token counts** | How much work is chunk inference versus recursive merging? |
| **Observed completion-critical chain** | For each logical call: predecessor IDs, dependency-ready time, queue wait, execution time, output availability, and the chain delaying the last completed document; differentiate dependency delays from GPU queue/worker contention |
| **Cost-estimator calibration and residuals (selected)** | Does a pre-execution cost proxy predict observed per-document work more accurately than source tokens, without evaluation-set leakage? |
| **GPU allocated/reserved/device memory and sampled activity** | Did batching fit, and is GPU capacity likely relevant? Memory or utilization alone is not proof of compute saturation or KV pressure |
| **Planning, tokenization, serialization, dispatch, shuffle and merge delays** | Are native Spark or non-GPU overheads hiding potential inference gains? |
| **Completeness, output tokens, cap hits, quality** | Did the configuration perform equivalent useful work? |

Use `S(p)=T(1)/T(p)` for strong-scaling speedup and `E(p)=S(p)/p` for efficiency, **using each policy/batching configuration's own measured one-worker baseline**. For any claim about a GPU-specific effect, report CPU and other host resources available as workers change. Do not sum overlapping durations as if they were sequential. Trace each chunk/merge task with document and dependency IDs. For critical-path analysis, report both dependency-chain spans and **observed wall-time delays**, including queueing, worker contention, and synchronization; the longest logical dependency chain alone does not always determine wall time when GPUs are shared. Distinguish an end-of-job worker tail from a true dependency-driven merge tail. Record host-local monotonic durations and a driver-observed job timeline; qualify cross-host event ordering when clocks are imperfect.

Randomize condition order in paired blocks with fixed seeds and stable evaluation manifests. Warm up processes consistently; report startup separately and do not silently exclude model-load or data-preparation work from an end-to-end claim. Present individual run values, medians, variation, effect sizes, and failures. Three repetitions are a minimum, not evidence of statistical equivalence. Confirm performance claims when differences are close to variability. Predefine rules for excluding measurements contaminated by other users' GPU/CPU workloads; retain and document exclusions.

Assess final summaries with ROUGE-L against available GovReport references and a small **preselected blinded** manual sample for factual support, coverage, and coherence. If batch execution changes generated work or degrades quality, qualify the throughput improvement rather than assume equal outputs. Pin metric implementation and evaluation rubric.

## 9. Scientific interpretation and threats to validity

- **Native Spark is already dynamic.** Equal-count and token-balanced policies are *partition-layout* choices; neither by itself changes Spark's work-conserving dispatch. A custom worker-pull implementation must prove it is different and compete with a tuned native baseline.
- **Cost prediction may add little information.** With fixed 2,048-token chunks, chunk counts often correlate closely with source tokens; compute-aware placement is justified only if calibrated merge/generation costs materially change predictions or assignments. Never fit the cost model on evaluation-run execution times.
- **Critical-path causality is not the same as correlation.** A late merge may be waiting for dependencies, an occupied GPU, or a barrier. Record readiness and queueing separately; observed timing traces explain the measured run, not a hypothetical perfect schedule.
- **Batch supply can be a scheduler effect.** Different partitions can expose different pools of ready independent requests. Fix the batching algorithm/admission limits and report realized occupancy; do not pretend nominal `B_high` is equal useful work on every policy.
- **Chunk-level scheduling changes more than balance.** Regrouping and dependency/barrier placement may differ. Charge those costs and interpret the comparison accordingly.
- **Length CV is not an isolated causal manipulation.** Different real GovReport documents may have different text, outputs, chunk rounding, and merging costs. Match source volume and provenance, record actual GPU work, and limit generalization.
- **Faster generation may mean less output.** Preserve source/merge coverage, track generated-token differences, and include quality evidence. A stable generation cap is not a promise of equal output tokens.
- **Historical hardware tests are not current benchmarks.** Restore the demonstrated three-GPU system; document current access, driver/runtime compatibility, and shared-resource contention. No fourth GPU or Nebula integration is required.
- **Negative results can be meaningful.** If small Spark partitions dominate token balancing, larger batches underfill, or scheduling overhead offsets reduced worker tails, report the measured operating boundary rather than overclaim improvement.

## 10. Implementation plan and research milestones

| Target | Completion criterion |
|---|---|
| **October 26–30** | Resolve authorized driver/runtime issues and restore three-worker concurrent inference; recover or implement complete source → chunk → inference → merge pipeline; pin environments |
| **By November 6** | Validate one persistent model per GPU, fixed graph and coverage, calibrated evaluation manifests, `K_main`, safe actual `B_high`, dependency/queue timing traces; freeze primary matrix |
| **November 7–17** | Complete three-GPU and 1–3 GPU core Experiment 1; complete paired batching interaction Experiment 2 with repeats and correctness/quality checks |
| **November 18–24** | Execute partition-count control and feasible supporting experiments; analyze completion-critical paths; screen estimated-compute balancing and batch underfilling, then decide whether any conditional treatment is warranted |
| **November 25–30** | Final analysis, confidence/variation checks, paper figures, and reproducibility materials; do not allow optional features to delay findings |
| **Early December / December 11** | Presentation and final report, including results, validity limitations, raw measurements, and reproduction commands |

Engineering tasks may proceed in parallel: (a) infrastructure/model persistence, (b) GovReport workload construction and correct merging, (c) Spark partitioning, (d) batching adapter, and (e) instrumentation/analysis. The schedule is a plan, not a claim that the cluster or pipeline is already operational.

**Completion priority:** retain the original heterogeneity/partitioning study, establish the new batching interaction, then complete the partition-size control. Add compute-aware balancing only if disjoint calibration shows a meaningful cost-estimation difference; collect critical-path traces in every core run. Implement adaptive batch waits, custom worker-pull, chunk-size changes, more GPUs, quantization, or additional serving engines only if measured bottlenecks and time justify them. If current cluster restoration fails, explicitly agree revised hardware availability and scope with the team/course staff rather than quietly redefining the work as a one-GPU project.

## 11. Expected contributions and deliverables

We expect to deliver:

1. A reproducible account of **when document-length variability causes unequal work** and whether token-aware Spark partitioning improves completion time.
2. A fair comparison of **equal-count, token-balanced, and properly sized native Spark partitions**, including the overhead and break-even considerations that motivated the original project.
3. A controlled explanation of **how real fixed GPU batching changes the relative value of Spark work partitioning** and where batch occupancy, padding, memory, and document dependencies limit that benefit.
4. Strong-scaling evidence for **one, two, and three RTX 3070 GPU workers**, with complete-document throughput and allocated GPU-time efficiency rather than utilization alone.
5. **Critical-path and merge-dependency evidence** explaining which workers and sequential dependencies determine completion and why apparent load balance may not produce end-to-end gains.
6. Selected evidence about chunk-granularity, weak scaling, and calibrated compute-cost prediction; adaptive batch formation and dynamic worker-pull **only if existing data justify them**.

Deliver the versioned source, exact dataset/model manifests, partition assignments, benchmark configurations, per-worker/batch/dependency traces, raw results, completeness/quality output, analysis scripts, documented exclusions, and reproduction instructions. Findings apply to the tested Qwen model, GovReport workload, fixed tensor-batching backend, and small GPU replica pool; they do not claim to characterize all LLM serving systems.

## References

[1] Y. Kwon et al. [*SkewTune: Mitigating Skew in MapReduce Applications*](https://doi.org/10.1145/2213836.2213840). SIGMOD 2012.

[2] K. Ousterhout et al. [*The Case for Tiny Tasks in Compute Clusters*](https://www.usenix.org/conference/hotos13/session/ousterhout). HotOS 2013.

[3] Y. Jin et al. [*S³: Increasing GPU Utilization during Generative Inference for Higher Throughput*](https://proceedings.neurips.cc/paper_files/paper/2023/file/3a13be0c5dae69e0f08065f113fb10b8-Paper-Conference.pdf). NeurIPS 2023.

[4] Y. Zhao et al. [*BlendServe: Optimizing Offline Inference with Resource-Aware Batching*](https://doi.org/10.1145/3779212.3790133). ASPLOS 2026.

[5] Y. Yu et al. [*Orca: A Distributed Serving System for Transformer-Based Generative Models*](https://www.usenix.org/conference/osdi22/presentation/yu). OSDI 2022.

[6] C. Lin et al. [*Parrot: Efficient Serving of LLM-based Applications with Semantic Variable*](https://www.usenix.org/conference/osdi24/presentation/lin-chaofan). OSDI 2024.

[7] Z. Zhou et al. [*LLM×MapReduce: Simplified Long-Sequence Processing using Large Language Models*](https://aclanthology.org/2025.acl-long.1341/). ACL 2025.

[8] K. Ousterhout et al. [*Making Sense of Performance in Data Analytics Frameworks*](https://www.usenix.org/conference/nsdi15/technical-sessions/presentation/ousterhout). NSDI 2015.

[9] Z. Huang et al. [*Efficient Attentions for Long Document Summarization*](https://aclanthology.org/2021.naacl-main.112/). NAACL 2021 (GovReport).

[10] Z. Zhang et al. [*SummN: A Multi-Stage Summarization Framework for Long Input Dialogues and Documents*](https://aclanthology.org/2022.acl-long.112/). ACL 2022.

[11] S. Liu et al. [*Optimizing LLM Queries in Relational Data Analytics Workloads*](https://proceedings.mlsys.org/paper_files/paper/2025/file/b5dc49f44db2fadc5c4d717c57f4a424-Paper-Conference.pdf). MLSys 2025.

[12] [Apache Spark 4.0.1, Job Scheduling](https://spark.apache.org/docs/4.0.1/job-scheduling.html) and [Standalone Mode](https://spark.apache.org/docs/4.0.1/spark-standalone.html); [Hugging Face Transformers, LLM Generation](https://huggingface.co/docs/transformers/en/llm_tutorial). Technical documentation; pin the deployed versions.

**Internal project evidence:** September 26 distributed Qwen pilot; GovReport length/context feasibility audit; October 23 GPU infrastructure investigation; implementation feasibility assessment; professor's generation starter. These establish historical feasibility and code reuse, **not the results of the proposed experiments**.
