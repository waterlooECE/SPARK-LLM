# Feature and Task Dependencies

This document defines the project stages, parent/child issue structure, and direct task dependencies.

Parent issues #3–#7 track stage completion. Implementation, experiment, and analysis work is performed in their child issues.

# Implementation tasks

## #3 Pipeline implementation

- #8 F1: Implement pinned GovReport dataset loader
- #10 F3: Qwen tokenization
- #11 F4: Implement deterministic 2,048-token chunking
- #12 F5: Preserve document and chunk identity through the pipeline
- #13 F6: Implement equal-document-count partitioning baseline
- #14 F7: Implement source-token-balanced partitioning
- #15 F8: Make partition count K configurable independently of GPU workers
- #17 F10: Implement persistent Qwen chunk summarization
- #18 F11: Implement deterministic multi-step summary merging

## #4 Measurement and correctness instrumentation

- #20 F13: Record job, LLM-stage, and Spark task runtimes
- #21 F14: Record per-worker busy and idle timelines
- #22 F15: Record token, chunk, and merge-call counters
- #23 F16: Measure token-aware partitioning overhead
- #24 F17: Sample GPU utilization during benchmark runs
- #27 F19: Save reproducible run configuration and results
- #28 F20: Validate run completeness and prevent silent truncation
- #30 F22: Record per-run workload statistics
- #36 F27: Compute documents/sec and source-tokens/sec throughput

## #5 Core experiments

- #9 F2: Finalize matched GovReport experiment workloads
- #32 F23: Implement reproducible benchmark runner
- #46 Run main partitioning and document-length-heterogeneity experiments
- #26 F18: Run controlled strong-scaling experiments

## #6 Supporting experiments

- #16 F9: Compare document-level and independent chunk scheduling
- #47 Run partition-granularity experiment (K = p vs. K > p)
- #33 F24: Run workload-size break-even experiment
- #34 F25: Run reduced weak-scaling experiments
- #35 F26: Measure Spark and runtime overhead breakdown

## #7 Analysis

- #48 Analyze experiment results and prepare report figures/tables
- #37 F28: Optional estimated-compute partitioning experiment

# Stage dependencies

```mermaid
flowchart LR
    A["Feasibility<br/>#2 #19 #29 #38<br/>COMPLETED"]

    P["Proposal<br/>#40 #43 #44<br/>→ #41 → #42"]

    I["#3<br/>Pipeline"]

    M["#4<br/>Instrumentation"]

    C["#5<br/>Core experiments"]

    S["#6<br/>Supporting experiments"]

    R["#7<br/>Analysis / report"]

    A --> P
    A --> I
    A --> M

    I --> C
    M --> C

    C --> S

    C --> R
    S --> R
```

Stage arrows show organizational progression. Native GitHub `Blocked by` relationships are defined at task level below.

# #3 Pipeline implementation

## Tasks

- #8 F1: Implement pinned GovReport dataset loader
- #10 F3: Qwen tokenization
- #11 F4: Implement deterministic 2,048-token chunking
- #12 F5: Preserve document and chunk identity through the pipeline
- #13 F6: Implement equal-document-count partitioning baseline
- #14 F7: Implement source-token-balanced partitioning
- #15 F8: Make partition count K configurable independently of GPU workers
- #17 F10: Implement persistent Qwen chunk summarization
- #18 F11: Implement deterministic multi-step summary merging

## Dependencies

```mermaid
flowchart LR
    I8["#8<br/>GovReport dataset loader"]

    I10["#10<br/>Qwen tokenization"]
    I11["#11<br/>2,048-token chunking"]
    I12["#12<br/>Preserve ID/order"]

    I13["#13<br/>Equal-count partitioning"]
    I14["#14<br/>Token-balanced partitioning"]
    I15["#15<br/>Configurable K"]

    I17["#17<br/>Qwen summarization"]
    I18["#18<br/>Merge summaries"]

    I10 --> I11
    I11 --> I12

    I10 --> I14

    I13 --> I15
    I14 --> I15

    I12 --> I18
    I17 --> I18
```

## Direct dependencies

- #11 is blocked by #10.
- #12 is blocked by #11.
- #14 is blocked by #10.
- #15 is blocked by #13 and #14.
- #18 is blocked by #12 and #17.

## Tasks with no direct blockers

- #8
- #10
- #13
- #17

# #4 Measurement and correctness instrumentation

## Tasks

- #20 F13: Record job, LLM-stage, and Spark task runtimes
- #21 F14: Record per-worker busy and idle timelines
- #22 F15: Record token, chunk, and merge-call counters
- #23 F16: Measure token-aware partitioning overhead
- #24 F17: Sample GPU utilization during benchmark runs
- #27 F19: Save reproducible run configuration and results
- #28 F20: Validate run completeness and prevent silent truncation
- #30 F22: Record per-run workload statistics
- #36 F27: Compute documents/sec and source-tokens/sec throughput

## Dependencies

```mermaid
flowchart LR
    X10["#10<br/>Qwen tokenization"]
    X14["#14<br/>Token-balanced policy"]
    X18["#18<br/>Merge summaries"]
    X9["#9<br/>Final workloads"]

    I20["#20<br/>Runtime recording"]
    I21["#21<br/>Worker timelines"]

    I22["#22<br/>Counters"]

    I23["#23<br/>Partitioning overhead"]

    I24["#24<br/>GPU utilization"]

    I27["#27<br/>Run config/results"]

    I28["#28<br/>Completeness"]

    I30["#30<br/>Workload stats"]

    I36["#36<br/>Throughput"]

    I20 --> I21

    X10 --> I23
    X14 --> I23

    X18 --> I28

    X9 --> I30

    I20 --> I36
    I22 --> I36
```

## Direct dependencies

- #21 is blocked by #20.
- #23 is blocked by #10 and #14.
- #28 is blocked by #18.
- #30 is blocked by #9.
- #36 is blocked by #20 and #22.

## Tasks with no direct blockers

- #20
- #22
- #24
- #27

# #5 Core experiments

## Tasks

- #9 F2: Finalize matched GovReport experiment workloads
- #32 F23: Implement reproducible benchmark runner
- #46 Run main partitioning and document-length-heterogeneity experiments
- #26 F18: Run controlled strong-scaling experiments

## Dependencies

```mermaid
flowchart LR
    X8["#8<br/>Dataset loader"]
    X10["#10<br/>Qwen tokenizer"]

    X27["#27<br/>Run config/results"]

    X3["#3<br/>Pipeline ready"]
    X4["#4<br/>Instrumentation ready"]

    I9["#9<br/>Finalize workloads"]
    I32["#32<br/>Benchmark runner"]

    I46["#46<br/>Main experiment matrix"]
    I26["#26<br/>Strong scaling"]

    X8 --> I9
    X10 --> I9

    X27 --> I32

    X3 --> I46
    X4 --> I46
    I9 --> I46
    I32 --> I46

    X3 --> I26
    X4 --> I26
    I9 --> I26
    I32 --> I26
```

## Direct dependencies

- #9 is blocked by #8 and #10.
- #32 is blocked by #27.
- #46 is blocked by #3, #4, #9, and #32.
- #26 is blocked by #3, #4, #9, and #32.

# #6 Supporting experiments

## Tasks

- #16 F9: Compare document-level and independent chunk scheduling
- #47 Run partition-granularity experiment (K = p vs. K > p)
- #33 F24: Run workload-size break-even experiment
- #34 F25: Run reduced weak-scaling experiments
- #35 F26: Measure Spark and runtime overhead breakdown

## Dependencies

```mermaid
flowchart LR
    X15["#15<br/>Configurable K"]
    X18["#18<br/>Merge summaries"]

    X5["#5<br/>Validated core experiment path"]

    I16["#16<br/>Document/chunk scheduling"]
    I47["#47<br/>Partition granularity"]
    I33["#33<br/>Break-even sweep"]
    I34["#34<br/>Weak scaling"]
    I35["#35<br/>Spark overhead breakdown"]

    X15 --> I16
    X18 --> I16

    X5 --> I47
    X15 --> I47

    X5 --> I33
    X5 --> I34
    X5 --> I35
```

## Direct dependencies

- #16 is blocked by #15 and #18.
- #47 is blocked by #5 and #15.
- #33 is blocked by #5.
- #34 is blocked by #5.
- #35 is blocked by #5.

# #7 Analysis

## Tasks

- #48 Analyze experiment results and prepare report figures/tables
- #37 F28: Optional estimated-compute partitioning experiment

## Dependencies

```mermaid
flowchart LR
    X5["#5<br/>Core experiment results"]
    X6["#6<br/>Supporting experiment results"]

    I48["#48<br/>Analyze results /<br/>prepare figures and tables"]

    I37["#37<br/>Optional estimated-compute<br/>partitioning"]

    X5 --> I48
    X6 --> I48

    X5 --> I37

    I48 -. "decision whether to run" .-> I37
```

## Direct dependencies

- #48 is blocked by #5 and #6.
- #37 is blocked by #5.

# Parallel work overview

```mermaid
flowchart LR
    subgraph READY["No direct blockers"]
        I8["#8 Dataset loader"]
        I10["#10 Tokenizer"]
        I13["#13 Equal-count policy"]
        I17["#17 Qwen inference"]

        I20["#20 Runtime instrumentation"]
        I22["#22 Counters"]
        I24["#24 GPU utilization"]
        I27["#27 Run configuration"]
    end

    I10 --> I11["#11 Chunking"]
    I11 --> I12["#12 ID/order"]
    I12 --> I18["#18 Merge"]
    I17 --> I18

    I10 --> I14["#14 Token-balanced policy"]

    I13 --> I15["#15 Configurable K"]
    I14 --> I15

    I8 --> I9["#9 Final workloads"]
    I10 --> I9

    I27 --> I32["#32 Benchmark runner"]

    P3["#3 Pipeline"] --> I46["#46 Main experiments"]
    P4["#4 Instrumentation"] --> I46
    I9 --> I46
    I32 --> I46

    P3 --> I26["#26 Strong scaling"]
    P4 --> I26
    I9 --> I26
    I32 --> I26
```

# Proposal tasks

## Tasks

- #40 Literature review: load balancing and distributed systems
- #43 Literature review: LLM inference and GPU scheduling
- #44 Literature review: long-document pipeline, dataset, and model
- #41 Final technical consistency review
- #42 Compile final PDF and submit

## Dependencies

```mermaid
flowchart LR
    I40["#40<br/>Load balancing /<br/>distributed systems"]

    I43["#43<br/>LLM inference /<br/>GPU scheduling"]

    I44["#44<br/>Long-document pipeline /<br/>dataset / model"]

    I41["#41<br/>Final technical<br/>consistency review"]

    I42["#42<br/>Compile final PDF<br/>and submit"]

    I40 --> I41
    I43 --> I41
    I44 --> I41

    I41 --> I42
```

## Direct dependencies

- #41 is blocked by #40, #43, and #44.
- #42 is blocked by #41.

# Completed feasibility and preparation work

- #2 Feasibility pilot
- #19 Multi-server Spark cluster
- #29 Validated pilot configuration
- #38 Dataset selection

Completed feasibility and preparation established:

- GovReport as the dataset;
- Qwen/Qwen2.5-1.5B-Instruct as the model;
- pinned dataset and model revisions;
- 2,048-source-token chunking;
- 256-token generation limit;
- multi-step merge feasibility;
- Spark → GPU → Qwen execution across the available RTX 3070 workers.

These decisions are inputs to the remaining implementation tasks.
