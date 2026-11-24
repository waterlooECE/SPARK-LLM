## Short proposal overview

```mermaid
flowchart TD
    A["GovReport documents"]
    B["Group whole documents into K Spark partitions"]
    C["Spark schedules partition tasks on available GPU workers"]
    D["Our code splits each document into chunks of up to 2,048 source tokens"]
    E["Qwen2.5-1.5B-Instruct (FP16) replica per GPU worker summarizes each chunk"]
    F["Merge chunk summaries in original order to produce one final summary per document"]

    A --> B --> C --> D --> E --> F
```

## Experiment 9 · More short chunks or one longer chunk?

Every setting uses the same 500 reports, 12 token-balanced Spark partitions,
one GPU, and the two-report window. The shared baseline uses a **2,048-token
chunk limit and one chunk per call**. The diagrams use the same example report
with 8,192 source tokens and show two settings with the same nominal limit of
8,192 source tokens per chunk-summary call. Dotted arrows mark inputs to Qwen.
[Experiment 9 settings](docs/experiments.md#9-input-shape-and-batching)

### A. Batch several short chunks

Keep the **2,048-token chunk limit** and vary the number of chunks per call.
At width 4, Qwen summarizes the four chunks in one batch and returns four
separate summaries. A merge call combines them in source order.

```mermaid
---
config:
    theme: base
    flowchart:
        nodeSpacing: 14
        rankSpacing: 20
---
flowchart LR
    A1["A1 · 2,048 tokens"] -.-> Batch["Qwen<br/>One call · four chunks"]
    A2["A2 · 2,048 tokens"] -.-> Batch
    A3["A3 · 2,048 tokens"] -.-> Batch
    A4["A4 · 2,048 tokens"] -.-> Batch

    Batch --> S1["S1"]
    Batch --> S2["S2"]
    Batch --> S3["S3"]
    Batch --> S4["S4"]

    S1 --> Ordered["S1 · S2 · S3 · S4<br/>Source order"]
    S2 --> Ordered
    S3 --> Ordered
    S4 --> Ordered
    Ordered -.-> Merge["Qwen<br/>Merge call"] --> Final["Final summary<br/>for report A"]

    classDef chunk fill:#FEF3C7,stroke:#B45309,color:#111827;
    classDef llm fill:#FFEDD5,stroke:#C2410C,color:#111827;
    classDef summary fill:#DBEAFE,stroke:#2563EB,color:#111827;
    classDef result fill:#DCFCE7,stroke:#15803D,color:#111827;
    class A1,A2,A3,A4 chunk
    class Batch,Merge llm
    class S1,S2,S3,S4,Ordered summary
    class Final result
    linkStyle default stroke:#3B82F6,stroke-width:2px;
    linkStyle 0,1,2,3,12 stroke:#DC2626,stroke-width:2px;
```

### B. Use one longer chunk per call

Keep the batch width at **one chunk per call** and raise the chunk limit.
With an 8,192-token limit, the example report fits in one chunk. Its chunk
summary is the final report summary. Reports that still need several chunks
are summarized one chunk at a time, then merged in source order.

```mermaid
---
config:
    theme: base
    flowchart:
        nodeSpacing: 14
        rankSpacing: 20
---
flowchart LR
    A["Report A<br/>One chunk · 8,192 tokens"] -.-> Call["Qwen<br/>One call · one chunk"]
    Call --> Final["Final summary<br/>for report A"]

    classDef chunk fill:#FEF3C7,stroke:#B45309,color:#111827;
    classDef llm fill:#FFEDD5,stroke:#C2410C,color:#111827;
    classDef result fill:#DCFCE7,stroke:#15803D,color:#111827;
    class A chunk
    class Call llm
    class Final result
    linkStyle default stroke:#3B82F6,stroke-width:2px;
    linkStyle 0 stroke:#DC2626,stroke-width:2px;
```
