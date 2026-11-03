# Spark-Based LLM Summarization

**Course:** ECE 750 T39: Scalable Computer System Design

**Project:** Spark-LLM

**Team:** Igor Tiapkin, Zifan Si, Muhammad Masood ur Rehman, Seamus Munkholm, Guneet Matharu, and Syed Ikram

**Consolidated proposal:** October 31, 2026

**Final report:** December 11, 2026

The [experiment plan](experiment-plan.md) gives the next workload and
configuration matrix, with the selection criteria for conditional studies.
It supplements the original experimental program below and preserves its
completed measurements.

## 1. Problem and motivation

We study long-document summarization with Apache Spark and a small pool of large language model (LLM) replicas, each running on a GPU. Longer documents generally require more source chunks and inference calls, including calls that merge intermediate summaries. Partitions with equal document counts can therefore take different amounts of time, leaving some workers idle while the remaining tasks finish.

Source-token balancing uses input length to estimate document work. Its cost includes counting tokens and sorting documents, followed by partition assignment and data movement. The estimate does not account for generated-token lengths or merge dependencies. Because Spark dispatches partition tasks dynamically, using more, smaller partitions may also reduce imbalance [1,2].

GPU tensor batching combines independent chunk requests in one inference call. Its effect on throughput depends on padding and end-of-sequence (EOS) positions, as well as memory capacity and the supply of ready requests [3–5]. Partition contents determine which requests are available together on a worker. If batching reduces inference time, preparation and dispatch may account for a larger share of job time; regrouping and merge dependencies may also limit the change in completion time [6–8].

The study measures the effect of workload-aware partitioning on complete-document performance under different levels of document-length variability. It also tests how GPU batching changes the policy comparison and examines the costs that limit scaling. The core study uses native Spark scheduling and does not require a new scheduler.

## 2. Research objective and questions

Determine when document-length heterogeneity affects load balance and job completion time, and whether source-token-balanced partitioning saves more time than its additional overhead. The evaluation measures completed-document throughput and allocated GPU-time efficiency as the worker count changes, while checking source coverage and summary quality.

The main research questions are:

1. **Heterogeneity:** With comparable document counts, source-token totals, and GAO/CRS composition, how does low, moderate, or high length variability affect task tails and the A/B policy difference?
2. **Native Spark scheduling:** When are smaller Spark partitions sufficient, and when does token-aware placement still justify its overhead?
3. **Partitioning × batching:** Does real fixed tensor batching change the relative performance of equal-count and token-balanced partitions? How do ready-request supply, occupancy, padding, EOS waste, and memory explain the interaction?
4. **Scaling and completion dependencies:** How do policies scale across one, two, and three matching GPUs? Which worker, queue, chunk, and merge events delay final completion?
5. **Selected supporting questions:** What changes when identical chunks are scheduled independently? At which tested workload sizes does balancing pay off, and can proportionally more GPUs sustain proportionally more work?

Estimated-compute placement is tested on selected conditions only if a screen using disjoint calibration data supports the comparison. Adaptive batch waiting and application-level worker-pull are conditional extensions; the main study does not depend on them.

A selected follow-up asks whether rolling document admission changes the supply
of ready requests and the benefit of token-balanced placement. A separate
request-order comparison tests whether earlier ready merges reduce complete-job
time. These questions follow the principal experiments and do not expand their
committed matrix.

## 3. Experimental system

| Component | Primary study control |
|---|---|
| Application and data | Complete summaries of unchanged GovReport `plain_text` training reports and their references [9] |
| Dataset identity | `launch/gov_report`, revision `32feeaede49fed993aef070bc4da09263fd0429a` |
| Model and tokenizer | `Qwen/Qwen2.5-1.5B-Instruct`, revision `989aa7980e4cf806f80c7fef2b1adb7bc71aa306` |
| Hardware | Three comparable RTX 3070 GPUs, 8 GiB each, historically identified as `ecetesla1`, `ecetesla2`, and `ecetesla4` |
| Model placement | One persistent complete FP16 replica per allocated GPU; no model parallelism or CPU/disk offloading |
| Distributed runtime | Spark standalone; Python 3.12.14, Spark 4.0.1, Java 21, PyTorch 2.6.0 with CUDA 12.4, Transformers 4.51.3; exact dependencies retained in the lockfile |
| Source chunking | Consecutive, nonoverlapping slices of at most 2,048 source tokens; every source token retained |
| Inference | Fixed prompts and chat template, SDPA backend, greedy decoding, natural EOS, at most 256 generated tokens per logical call |
| Merging | Source-derived, ordered, bounded recursive graph; width one; singleton groups carried forward |
| Chunk batching | Actual left-padded tensor `generate()` calls; batch width one or a separately validated higher width |
| Cache and CPU controls | Local pinned assets; model/KV-cache reuse within a worker process; no completed-summary reuse across measured runs; one PyTorch CPU thread per replica |
| Primary execution controls | Fixed `K_main`, FIFO ready order, bounded document admission, no batch-formation wait |

### Execution pipeline and control boundary

```mermaid
flowchart TD
    A[Frozen GovReport document manifests] --> B[Read canonical source and verify hashes]
    B --> C[Tokenize all source content and build fixed merge graphs]
    C --> D[Assign whole documents to K Spark partitions]
    D --> E[Spark dispatches partitions to p GPU workers]
    E --> F[Reuse one model per GPU process]
    F --> G[Batch ready chunk requests within bounded document windows]
    G --> H[Restore source order and execute fixed merges]
    H --> I[Write one final summary per input document]
    I --> J[Validate completeness and retain timing, traces and outputs]
    E -.-> J
    G -.-> J
    H -.-> J
```

The application sets partition count `K` and GPU count `p`, assigns documents to partitions, and defines the chunk/merge workflow and batching rules. Those rules include admission limits and the order of ready requests. Spark chooses the worker that executes each partition, so both placement policies use native dynamic dispatch without permanent document ownership on a physical GPU.

In document-owned execution, each report's chunk and merge calls stay in one partition task on one worker. A bounded FIFO window admits reports, whose ready chunks are batched in source order before scalar merging. Independent chunks from the admitted reports may share a batch. Both placement policies use the same admission limits and request-selection rules.

This is fixed tensor batching: one `generate()` call processes a tensor containing several requests. Continuous batching would admit requests while generation is in progress, and is outside the core study. Concurrent Spark tasks alone do not establish GPU tensor batching.

Model-load records identify the process and GPU, allowing reuse to be checked across tasks and stages. The driver prepares inputs and token IDs, which Spark distributes to partitions. Outputs and execution evidence are collected for validation, with traces written to shared storage. The design uses driver-side ingestion and does not require a separate serving engine.

### Merge and context correctness

The source chunk IDs and a conservative prompt/output budget determine the merge topology before generation. Each child summary has at most 256 content tokens; separator and exact chat-wrapper costs determine a safe fan-in within the 32,768-token context and configured merge payload cap of 32,000 tokens. Actual requests are checked against these limits. Generated summary lengths do not change the graph [7,10].

Every chunk summary is consumed in source order. One-chunk reports use their chunk summary as the final summary. Larger reports use the same recursive procedure in every matched treatment. No source or intermediate summary may be silently truncated. Keeping the graph fixed does not guarantee identical generated text across tensor-batch shapes; generated work and quality remain measured outcomes.

## 4. Established feasibility and evidence boundaries

**Evidence context, November 2, 2026.** The first-repetition paragraph below
records an earlier 18-run checkpoint. The [maintained paper and evidence map](../report/evidence-map.md)
cover 165 accepted runs across seven benchmark campaigns, including the completed
84-run main study. The measured implementation uses exact token slicing. The
historical feasibility notes retain earlier design alternatives and numerical
observations; primary logs for the September GPU timings and the exact
300-report selections were not recovered in the local sources checked. Later
retained measurements support the implemented system, without verifying those
exact historical values.

Local feasibility records document the September 26 three-worker concurrent Qwen pilot, representative 2,048-token inference within an 8 GiB RTX 3070, and a token-length audit of all 17,519 GovReport training reports (CV approximately 0.802). The earlier one-shot merge estimate covered 17,518 reports; the remaining report fit a recursive design by calculation. Those estimates depended on the pilot's token and summary assumptions and are not proof of every assembled production request. The pilot's matched 300-report selections were feasibility workloads, not the frozen evaluation sets.

The later proposal recorded infrastructure problems in October. Saved October 30–31 artifacts document subsequent three-host FP16 capacity checks at widths 1, 2, and 4, together with maximum-length scalar merging and complete-document calibration.

The frozen study uses `K_main=12` and `B_high=4`, with two admitted reports per window. Each matched evaluation manifest contains 48 reports, totaling 488,256 source tokens with 30 GAO / 18 CRS reports. The achieved CVs are approximately 0.097, 0.471, and 0.867. Separate calibration uses eight reports. Example templates contain candidate settings and are not substitutes for this frozen specification.

A saved local snapshot contains accepted evidence for the first repetition of the 18 scalar core configurations. It does not establish results across repetitions or a conclusion about relative policy performance. Historical pilots, calibration runs and development correctness checks are separate from benchmark repetitions. These artifacts describe past execution and do not establish current server availability or experiment progress.

The [feasibility summary](feasibility-check/feasibility-pilot-summary.md) records the pilot. Repository-relative artifact paths for the later checks are:

- Data preparation: `output/data-preparation-2026-10-30/validation.json`.
- Capacity and calibration: `results/experiments/step-04-fp16-batching-calibration-fixed-20261030T220803Z/calibration-audit.json`.
- First scalar repetition: `results/analysis/study-fp16-20261031T102217Z/repetition-1-20261031T144033Z/audit/validation.json`.

These working artifact directories are ignored by Git. The following sections define the research methodology.

## 5. Workloads and experimental controls

### Controlled document-length variability

Select low-, moderate-, and high-variability workloads from canonical, unchanged GovReport reports using the pinned Qwen tokenizer. Do not split, concatenate, or rewrite reports to manufacture length distributions. Match document count, total source-token volume, and GAO/CRS composition approximately across profiles, declaring tolerances before selection. Direct policy and batching contrasts use exactly the same ordered document IDs and source content.

Each manifest records document count and source composition, together with total source tokens, mean/median/maximum length and CV. Execution records add chunk and merge counts, model-input and generated tokens, EOS/cap-hit rates, and quality measurements.

Different profiles contain different reports. Matching source volume and composition therefore cannot isolate CV from content differences or from the effects of chunk rounding, generation length and merge demand.

Calibration and evaluation are disjoint by source content, not only ID. Calibration chooses feasible evaluation size, `K_main`, batch limits, and admission controls before primary measurements. An unchanged uniformly sampled natural subset supplies a selected external-validity check. Its sampling rule permits overlap with the length-targeted sets, but the four retained main-study manifests are source-disjoint. It is not independent replication of every profile. The retained 48-report selections supersede the feasibility-only 300-report examples; a new study must declare and freeze its own calibrated settings before observing policy outcomes.

### Equivalent useful work

Matched treatments use the fixed model and runtime controls in Section 3, including FP16 weights and the pinned checkpoint/tokenizer. Prompts and source tokens remain the same, with identical chunk boundaries, decoding/output budgets, merge graphs and context rules. CPU controls, cache behavior and result acceptance criteria also remain fixed. An experiment changes only its declared treatment, such as partitioning policy or batch width.

A successful run produces exactly one nonempty accepted final summary for every input report, with every required chunk and merge call present exactly once. Preserve failures, retries, incomplete work, and exclusions. A shorter generated output is not automatically a throughput improvement at equivalent quality.

### Batch calibration

Batch calibration checks left padding, attention masks and EOS/pad handling, then verifies batch membership and memory use at the maximum admitted input/output lengths on every required GPU. Width two is checked before width four; the frozen study has capacity evidence for width four. Merge width stays at `B_merge=1`.

Measurements record achieved chunk widths and partial batches. They also account for padding, EOS-inactive slots and generated tokens, with OOM/failure records and allocated/reserved/device memory. The configured maximum width is separate from the widths that actually execute.

## 6. Placement policies

**A: Equal document count.** Deterministically order IDs, shuffle using a fixed seed without using lengths for placement, and distribute reports so counts differ by at most one across `K` partitions.

**B: Source-token balanced.** Sort whole reports longest first and repeatedly assign the next report to the partition with the lowest source-token total, using deterministic tie-breaking. Retain token counts as an estimate, not proof of equal runtime.

Both policies use the same documents, `K`, `p`, inference settings, and batching algorithm. Preparation and tokenization common to both policies are charged to both; incremental counting, sorting, assignment, serialization, repartitioning, and dispatch costs remain inside end-to-end time.

Choose `K_main` during calibration, using a value above the maximum worker count so that native Spark can dispatch further tasks as workers finish. Freeze partition membership within each strong-scaling series: changing `p` does not change `K` or the document assignment. The separate `K=p` comparison measures the effect of granularity.

**C: Estimated-compute balanced, selected.** Fit a source-available document-cost proxy from disjoint calibration, such as predicted chunk count × calibrated chunk cost plus fixed merge count × calibrated merge cost. Refine by length class only if calibration supports it. Use held-out calibration to compare prediction residuals with source-token estimates, then check whether source-only target assignments materially differ. No evaluation-run timings, outputs, or future information enter placement. Include prediction/planning overhead. A negative screen is sufficient; no full C matrix is promised.

## 7. Experimental program and bounded scope

| Experiment | Treatment and fixed controls | Distinct principal configurations |
|---|---|---:|
| **1. Core heterogeneity and strong scaling** | Low/moderate/high × A/B × `p=1,2,3`; `K=K_main`, `B_chunk=B_merge=1`; same manifest and partition membership within each scaling series | 18 |
| **2. Core batching interaction** | Low/high × A/B at `p=3`, same `K_main`; width one versus validated `B_high`; reuse four scalar cells from Experiment 1 | 4 additional |
| **3. High-priority partition-count control** | High variability × A/B, `p=3`, scalar chunks; `K=p` versus `K_main`; reuse the two `K_main` cells | 2 additional |

The principal envelope is **22 core configurations plus two partition controls: 24 configurations and 72 warm-treatment runs at three repetitions**. Calibration, correctness checks, selected cold treatments, quality work, confirmation repeats, and supporting studies are outside that count. A separate four-condition natural A/B × batch-width check adds 12 runs if all selected cells are evaluated. The budget is a configuration count, not a GPU-hour prediction.

Experiment 2 measures the change in the token-balanced-minus-equal-count runtime contrast between scalar and batched execution on the same documents. Explain this difference of differences with occupancy, ready supply, padding/EOS waste, inference time, memory, and worker/merge tails. It is a targeted interaction, not a full batch × variability × GPU-count factorial study. Do not infer batched strong scaling without that batching treatment's own one-GPU baseline.

Use complete-job calibration to budget `sum(p × T)` plus launcher/startup allowances, reruns, and analysis. If an envelope is infeasible, agree and freeze a smaller matched evaluation or predeclared scaling subset before primary comparisons. Hardware changes require an explicit revised scientific scope; a one-GPU fallback cannot silently establish the proposed three-GPU scaling claims.

### Selected supporting studies retained from the original proposal

#### 4. Document-owned versus independent chunks

At fixed `p=3`, chunk-stage `K`, corpus and batch treatment, distribute identical source chunks independently. Regroup their summaries by document, restore source order and apply the same merge graph. Whole-document A/B assignments determine merge placement in the independent path; both use the common round-robin chunk layout.

Complete-job time includes the shuffle and regrouping, as well as synchronization, scheduling and merging. Where the document-owned path merges locally and the independent path introduces a global barrier, interpret the result as an execution-policy comparison. A separate control with common barriers and merge placement may isolate the distribution-unit effect where feasible.

#### 5. Balancing overhead and workload-size break-even

Compare A/B at two or three calibration-selected sizes with comparable length distributions. Keep `p=3`, `K` and batch settings fixed. Complete-job time includes tokenization and incremental planning/data-movement costs once. Report whether savings exceed overhead at each tested size; a few observations do not establish a universal token threshold.

#### 6. Reduced weak scaling

For selected length distributions, compare A/B at `p=1,2,3` while increasing document count and source-token demand approximately in proportion to workers, with comparable `K/p`. Report runtime and throughput per allocated GPU, including departures from constant completion time. Work and `K` change in this study, so it is evaluated separately from strong scaling.

#### 7. Selected compute-aware placement

After the disjoint calibration screen, compare C with A/B on one high-variability manifest at `p=3`, fixed `K_main` and one compatible batch treatment. The present estimator supports scalar document-owned execution. Existing A/B observations can be reused only when scientific and software controls match.

Compare prediction residuals and partition demand with observed worker drain and full-job time. Include planning cost in the evaluation.

These studies preserve the original research questions without multiplying every secondary variable into the core matrix. Their selected cells and budgets are declared separately.

### Selected follow-up: local admission and request ordering

After the principal and selected supporting experiments, investigate whether
local request supply limits batching or delays final completion. Application
dependencies motivate this question [6]. First inspect the completed traces and
use disjoint calibration to check larger bounded document windows and feasible
FP16 batch widths. Change those controls separately so that extra ready supply
can be distinguished from a change in scheduling.

The main extension compares the current window rule with **bounded rolling
admission**. Under the window rule, all admitted reports finish before the next
window starts. Rolling admission instead admits the next report from the same
partition whenever a completed report releases a slot. Initially retain the
same two-report cap and the same chunk-batch width. Use the same deterministic
rule for selecting ready requests in both treatments. Check that rolling
admission actually changes execution opportunities; some FIFO rules may
reproduce the windowed order and leave little scope for improvement.

A separate ablation compares rolling FIFO with **priority for ready merges**. A merge
can run only after its original children finish. Give waiting requests an aging
rule to prevent starvation. Declare the priority rule before evaluation, using
disjoint development data for any fitted cost estimates. Prioritizing a merge
can delay a full chunk batch, so earlier document completion need not imply a
faster complete job.

Keep FP16 and the fixed source chunks, with the same merge graph and child
order. Each GPU executes one physical call at a time, and merges remain scalar.
No active request or KV state moves between workers. Revalidate memory capacity
for the changed execution path even when the admission cap is unchanged.

Use selected matched workloads on three GPUs to compare A/B placement under
each retained admission rule. Measure the change in the A/B job-time contrast
alongside absolute time and documents per allocated GPU-hour. Record admitted
document counts and ready-queue depth, with waiting times for ready merges and
final-worker drain to explain the result. Apply the existing coverage and
automated-quality checks to every treatment.

Freeze a separate, bounded campaign after the mechanism checks, with paired
randomized repetitions and fresh matched baselines. A changed implementation
cannot silently reuse earlier baseline timings. These comparisons test the
interaction on three GPUs; scaling claims require their own one-GPU baselines.
The [extension assessment](../../research/study-extensions/assessment.md) and
[methodology](../../research/study-extensions/methodology.md) provide supporting
designs without committing every candidate to execution.

### Conditional continuous-batching comparison

If fixed-batch measurements show substantial EOS-inactive work or repeated
batch-boundary waits despite adequate ready supply, compare the tuned FP16
reference with one persistent continuous-batching engine per GPU [5]. Preserve
the application graph and source coverage under the same per-device memory
limit. Include initialization and request-delivery costs in complete-job time.
A backend change can also change kernels and numerical behavior; interpret the
initial result as a comparison of complete backend configurations. Isolating
continuous batching requires controls within the chosen engine. This broader
comparison has lower priority than the local scheduling extension and requires
its own compatibility, capacity and output validation.

### Conditional and noncore extensions

**8. Bounded batch-formation wait** is conditional on evidence that waiting can supply additional independent requests within the same admission bound. Compare dispatch-when-ready with one calibrated bounded wait while fixing batch width, queue, policies, workload, and GPU count. Include intentional waiting in time and report occupancy, latency, memory, padding/EOS waste, and useful throughput. A synchronous window with all chunks already ready does not establish a reason to wait.

**9. Bounded document worker-pull** is conditional on reproducible worker tails after native Spark partition sizing and batching calibration. Compare static whole-document GPU ownership with a coordinator that admits a new document when a worker slot becomes free, using the same adapter and admission rules. Admitted chunks and merges stay on their GPU; active requests and KV state do not migrate.

Include the fastest measured native Spark configuration as a system comparator and account for coordination cost. Because native Spark already dispatches tasks dynamically, the comparison must distinguish the worker-pull mechanism and establish whether it changes completion time enough to justify that cost.

### Optional NF4 and batching study

The principal scheduling study uses FP16. An optional supporting comparison
asks whether NF4 weight quantization improves complete-document throughput on
the same 8 GiB GPUs while meeting the summary-quality requirements. NF4 is a
four-bit format described in QLoRA [13]. The comparison evaluates this specific
implementation on our workload.

Keep the source checkpoint, tokenizer and prompts fixed, with the same source
coverage, chunk size, decoding limits and merge graph. Compare FP16 and NF4 at
common batch widths, then evaluate separately calibrated operating points if
memory savings allow a different useful width. The latter changes weight format
and batch width jointly. Capacity checks include full output lengths and the
longest scalar merge on every admitted GPU.

Retain generated-token counts and actual batch occupancy alongside memory and
complete-job timing. Assess per-document ROUGE-L and output completeness.
Quantization during loading remains inside initialization and complete-job time.
The [NF4 guide](../guides/quantization.md) uses the existing campaign, bundle and
export tools. This optional comparison is outside the principal matrix.

Chunk-size sensitivity remains a separate **noncore option**. It changes call
counts and merge work, with possible effects on summary quality, so it is not
equivalent to changing only placement or batch width. Heterogeneous fourth-GPU
execution and CPU/GPU preparation overlap are also outside the core study.
No fourth GPU or additional serving infrastructure is assumed. Optional features
do not expand the promised principal matrix merely because code exists.

## 8. Measurements and analysis

| Measurement | Definition and interpretation |
|---|---|
| Complete-job wall time `T` | Authoritative driver monotonic interval from configuration/raw-source preparation through written summaries, acceptance record, and completeness/trace checks; retain exact boundaries with every run |
| Startup and LLM-stage time | Report initialization/warmup separately while retaining it in complete-job time; LLM-stage interval spans first to last native Spark task doing inference |
| Throughput | Accepted documents/s, source tokens/s, and `3600N/(pT)` completed documents per allocated GPU-hour, including allocated idle capacity |
| Load imbalance | Native task median/max and max/median ratio, worker generation/busy intervals, no-generation windows, final-worker drain; p95 only with enough tasks (current analysis threshold: 20), no small-sample p99 |
| Useful and generated work | Exact source/chunk coverage, stage-specific input/prompt/payload/generated tokens, chunk/merge counts, EOS and cap-hit rates |
| Batching and memory | Actual physical widths, shared batch IDs, partial batches, padding/EOS-inactive slots, synchronized generation times, per-worker allocated/reserved/device peaks and sampled activity |
| Ready work, selected follow-up | Admitted-document counts, ready chunk/merge queue depth, admission delay and ready-merge waiting time under each local scheduling rule |
| Overhead | Raw resolution/checksums, canonicalization, tokenizer initialization/tokenization, graph construction, sorting/assignment, native serialization/shuffle counters, dispatch and barrier delays |
| Observed completion chain | Stable chunk/merge IDs and predecessors; dependency readiness, admission/queue entry, dispatch, execution, output availability, and document completion; report resource contention alongside dependency delays |
| Correctness and quality | One accepted summary per report; exact required calls, failures/exclusions, source/reference/output hash validation, and ROUGE-L against references |

Complete-job time includes preparation and model loading, followed by the configured warmup and document processing. Timing ends after outputs are written and traces pass acceptance checks, so data movement and merging remain within the measured job. Spark shutdown and offline analysis, including ROUGE scoring, occur after this interval. Launcher elapsed time is recorded separately.

A warm treatment initializes a new replica and performs the declared warmup before document processing; model loading remains in complete-job time, and completed summaries are not reused across runs. Selected cold comparisons declare their warmup settings and timing boundaries.

Use each policy/configuration's own measured one-worker baseline for strong scaling: `S(p)=T(1)/T(p)` and `E(p)=S(p)/p`. For weak scaling report `T(p)/T(1)` and time efficiency `T(1)/T(p)` together with actual per-worker source demand. Record CPU/host resources as worker count changes; speedup is not automatically attributable solely to GPUs.

Spark task counters and nested driver phases can overlap, as can timings recorded for members of the same batch. They cannot be added to obtain wall time; generation time is counted once per physical batch. Device utilization covers the whole GPU, and a gap in generation can include CPU work or waiting, so these measurements alone do not establish per-process utilization or saturation.

Driver task bounds and host-local monotonic durations place events on a global timeline with uncertainty. Cross-host clocks are not subtracted without synchronization. In independent mode, consumer receipts record local availability after transport and regrouping. The latest-predecessor chain describes the dependencies and delays observed in that execution; it does not establish the outcome of a different schedule.

Use fixed seeds to randomize paired policy blocks, with at least three repetitions. Report the individual observations and their medians, together with variation and paired effect sizes. Failure and exclusion records include retry timing.

Staged scalar, partition-count and batching campaigns measure treatments at different times. Record those gaps and account for drift when reusing scalar controls. Effects close to run variability need confirmation; three repeats do not establish statistical equivalence. Predeclare contamination/exclusion rules, keep excluded evidence, and distinguish benchmark repetitions from calibration and correctness checks.

Assess summaries automatically with pinned `rouge-score==0.1.2` ROUGE-L (Porter stemming, per-document macro average), alongside output completeness and hash validation. Preserve output hashes and generated-token differences. ROUGE-L measures reference overlap; it does not establish factual accuracy, information coverage or coherence. Human review is outside scope. A performance claim involving different output work must report the measured quality differences and this limitation.

Offline analysis adds ROUGE-1 and ROUGE-2 with the same stemming and aggregation.
Per-document comparisons distinguish identical summary text from changed outputs
and report paired score differences. These additional measurements use verified
local copies and leave benchmark timing and acceptance records unchanged.

An offline acceptance check names the required matched pairs and revalidates their
controls. Complete, compatible pairs with identical summary text pass relative
output preservation. Changed text remains inconclusive without a separately
defined acceptance rule; missing or incompatible required evidence cannot pass.
This decision concerns the named pairs and does not establish factual accuracy
or completion of other campaign runs.

### Optional factual-consistency pilot

LongDocFACTScore is an optional follow-up after the principal comparisons [14].
It scores summary sentences against retrieved source passages using BARTScore.
Its published validation uses scientific documents, so suitability for GovReport
requires investigation. It is outside the principal experiment matrix and does
not gate the core performance analysis.

A small preselected sample covers different source lengths and includes matched
baseline/candidate outputs where text changes. The pilot uses a separate pinned
environment and records scoring coverage, with runtime and failures. Controlled
factual changes and checks for evidence truncation can expose evaluator failures,
but do not establish accuracy on GovReport. Results are automated estimates of
factual consistency, not percentages of factually correct claims.

## 9. Threats to validity and interpretation

- Source-token balancing may have little effect once native Spark has enough partitions. Report the conditions under which the measured difference is negligible.
- Real-document profiles differ in content and generated/merge demand, so CV is not an isolated causal intervention. Natural-subset checks broaden evidence only within their sampling limits.
- Fixed source chunks often make compute proxies nearly proportional to tokens. A more complex estimator needs held-out predictive and assignment evidence, not evaluation leakage.
- Batch width and ready supply interact with partition contents. Report realized useful occupancy, not just nominal settings, and distinguish memory feasibility from speed.
- Independent chunks change communication and synchronization as well as placement. Charge those costs and name the comparison accordingly.
- Faster completion can reflect less generated work or worse summaries. Preserve completeness, output lengths, and quality evidence.
- Shared hardware, CPU resources, startup, instrumentation, and clock uncertainty can obscure small effects. Historical GPU tests establish feasibility, not current availability or completed research results.
- A late final merge can reflect dependencies, a busy worker, admission order, or a barrier. Correlation with a tail does not isolate its cause.

## 10. Expected contributions and deliverables

The project will measure the effects of document-length variability and source-token balancing under native Spark scheduling, including the cost of preparing balanced partitions. The batching comparison and one-to-three-GPU strong-scaling study will relate completion time to worker activity and merge dependencies. Selected supporting studies address independent chunks, workload-size break-even and reduced weak scaling, with compute-aware placement subject to its calibration screen.

The project will provide versioned source and resolved configurations, with model/dataset identities, workload and partition manifests, and fixed merge graphs. Raw task/batch/dependency traces and final summaries will accompany the completeness and quality evidence, including failure and exclusion records. Saved results and the analysis/figure scripts will support reproduction.

Principal conclusions are limited to the tested Qwen/GovReport system and fixed
tensor-batching backend. Any continuous-batching comparison has separate
conclusions limited to its tested engine and settings.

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

[13] T. Dettmers et al. [*QLoRA: Efficient Finetuning of Quantized LLMs*](https://arxiv.org/abs/2305.14314). 2023; especially section 4's pretrained-model format comparisons.

[14] J. A. Bishop, S. Ananiadou and Q. Xie. [*LongDocFACTScore: Evaluating the Factuality of Long Document Abstractive Summarisation*](https://aclanthology.org/2024.lrec-main.941/). LREC-COLING 2024.
