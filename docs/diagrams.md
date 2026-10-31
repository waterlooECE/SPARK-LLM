# Approach diagrams

These diagrams illustrate selected approaches from the [experiment guide](experiments.md).
The [proposal](proposal/proposal.md) defines the full study and its controls.
Numbers in the diagrams are examples, not measured results.

Longer documents generally require more work. Assigning equal numbers of
documents to Spark partitions can therefore leave some workers idle while other
partitions are still processing.

## GPU processing and idle time

```mermaid
---
config:
    theme: base
    themeVariables:
        taskBkgColor: "#F2C600"
        taskBorderColor: "#F2C600"
        doneTaskBkgColor: "#DEDEDE"
        doneTaskBorderColor: "#DEDEDE"
        sectionBkgColor: "#FFFFFF"
        sectionBkgColor2: "#FFFFFF"
        altSectionBkgColor: "#FFFFFF"
    gantt:
        displayMode: compact
        barHeight: 30
        barGap: 18
        leftPadding: 70
        fontSize: 14
        sectionFontSize: 16
---
gantt
    dateFormat X
    axisFormat %Ss
    tickInterval 1second
    todayMarker off

    section GPU 1
    Processing :g1, 0, 3s
    Idle       :done, i1, after g1, 6s

    section GPU 2
    Processing :g2, 0, 4s
    Idle       :done, i2, after g2, 5s

    section GPU 3
    Processing :g3, 0, 9s
```

## Partitioning strategies

### Equal document-count grouping

Each partition receives approximately the same number of whole documents, regardless of their lengths.

```mermaid
---
config:
    theme: base
    block:
        padding: 2
---
block-beta
    columns 34
    EA["Partition 1<br/>26k tokens"]:8 EAD1["10k"]:10 EAD2["9k"]:9 EAD3["7k"]:7
    EB["Partition 2<br/>10k tokens"]:8 EBD4["6k"]:6 EBD5["2k"]:2 EBD6["2k"]:2 space:16

    classDef label fill:#FFFFFF,stroke:#FFFFFF,color:#111111;
    classDef d1 fill:#FAE100,stroke:#FFFFFF,stroke-width:2px,color:#111111;
    classDef d2 fill:#DFDFDF,stroke:#FFFFFF,stroke-width:2px,color:#111111;
    classDef d3 fill:#EBAB00,stroke:#FFFFFF,stroke-width:2px,color:#111111;
    classDef d4 fill:#FF9800,stroke:#FFFFFF,stroke-width:2px,color:#111111;
    classDef d5 fill:#F2EDA8,stroke:#FFFFFF,stroke-width:2px,color:#111111;
    classDef d6 fill:#EF9BAA,stroke:#FFFFFF,stroke-width:2px,color:#111111;
    class EA,EB label
    class EAD1 d1
    class EAD2 d2
    class EAD3 d3
    class EBD4 d4
    class EBD5 d5
    class EBD6 d6
```

### Token-balanced document grouping

Token balancing assigns the same whole documents to partitions with approximately equal total source-token counts. The number of documents per partition can differ.

```mermaid
---
config:
    theme: base
    block:
        padding: 2
---
block-beta
    columns 34
    BA["Partition 1<br/>18k tokens"]:8 BAD1["10k"]:10 BAD4["6k"]:6 BAD5["2k"]:2 space:8
    BB["Partition 2<br/>18k tokens"]:8 BBD2["9k"]:9 BBD3["7k"]:7 BBD6["2k"]:2 space:8

    classDef label fill:#FFFFFF,stroke:#FFFFFF,color:#111111;
    classDef d1 fill:#FAE100,stroke:#FFFFFF,stroke-width:2px,color:#111111;
    classDef d2 fill:#DFDFDF,stroke:#FFFFFF,stroke-width:2px,color:#111111;
    classDef d3 fill:#EBAB00,stroke:#FFFFFF,stroke-width:2px,color:#111111;
    classDef d4 fill:#FF9800,stroke:#FFFFFF,stroke-width:2px,color:#111111;
    classDef d5 fill:#F2EDA8,stroke:#FFFFFF,stroke-width:2px,color:#111111;
    classDef d6 fill:#EF9BAA,stroke:#FFFFFF,stroke-width:2px,color:#111111;
    class BA,BB label
    class BAD1 d1
    class BBD2 d2
    class BBD3 d3
    class BAD4 d4
    class BAD5 d5
    class BBD6 d6
```


## Document-owned pipeline

```mermaid
flowchart TD
    A["GovReport documents"]
    B["Driver verifies and tokenizes documents, then plans source chunks and merge graphs"]
    C["Assign whole documents to K Spark partitions"]
    D["Spark schedules partition tasks on available GPU workers"]
    E["Persistent Qwen replica batches independent chunk requests on each GPU worker"]
    F["Merge chunk summaries in original order to produce one final summary per document"]

    A --> B --> C --> D --> E --> F
```

### Why GovReport

- **Long documents:** The reports are suitable for testing chunk-based summarization.
- **Different document lengths:** Length variation supports experiments on workload imbalance.

## Experiment diagrams

### Document-length variation

- **Change:** Document-length variation increases from similar lengths to a mix of short and long documents.
- **Fixed:** 3 GPU workers and the same partition count.
- **Compare:** Equal document-count grouping versus source-token-balanced grouping at each level.
- **Purpose:** To measure whether token balancing changes total runtime and how the difference depends on document-length variation.

```mermaid
---
config:
    theme: base
    block:
        padding: 8
---
block-beta
    columns 12
    H0["Document lengths<br/>(source tokens)"]:3 H1["Equal document-count grouping"]:4 space H2["Source-token-balanced grouping"]:4
    LOW["Similar lengths<br/>6k, 6k, 6k<br/>6k, 6k, 6k"]:3 L1["Measure total runtime"]:4 LV["vs"] L2["Measure total runtime"]:4
    MOD["Moderate differences<br/>3k, 3k, 6k<br/>6k, 9k, 9k"]:3 M1["Measure total runtime"]:4 MV["vs"] M2["Measure total runtime"]:4
    HIGH["Large differences<br/>1k, 1k, 2k<br/>2k, 10k, 20k"]:3 H3["Measure total runtime"]:4 HV["vs"] H4["Measure total runtime"]:4

    classDef heading fill:#FFFFFF,stroke:#FFFFFF,color:#111111;
    classDef workload fill:#DFDFDF,stroke:#FFFFFF,color:#111111;
    classDef count fill:#FAE100,stroke:#FFFFFF,color:#111111;
    classDef tokens fill:#FED34C,stroke:#FFFFFF,color:#111111;
    class H0,H1,H2,LV,MV,HV heading
    class LOW,MOD,HIGH workload
    class L1,M1,H3 count
    class L2,M2,H4 tokens
```

### Strong scaling

- **Change:** GPU count increases from one to three while the documents and partition layout stay fixed for each grouping method.
- **Compare:** Runtime on two and three GPUs relative to each grouping method's one-GPU baseline.
- **Purpose:** To measure how adding GPUs affects runtime and whether token balancing improves scaling.

```mermaid
---
config:
    theme: base
    block:
        padding: 8
---
block-beta
    columns 4
    METHOD["Grouping method"] BASE["1 GPU"] TWO["2 GPUs"] THREE["3 GPUs"]
    COUNT["Equal document-count grouping"] C1["Measure baseline runtime"] C2["Compare with 1 GPU"] C3["Compare with 1 GPU"]
    TOKENS["Source-token-balanced grouping"] T1["Measure baseline runtime"] T2["Compare with 1 GPU"] T3["Compare with 1 GPU"]

    classDef heading fill:#FFFFFF,stroke:#FFFFFF,color:#111111;
    classDef method fill:#DFDFDF,stroke:#FFFFFF,color:#111111;
    classDef count fill:#FAE100,stroke:#FFFFFF,color:#111111;
    classDef tokens fill:#FED34C,stroke:#FFFFFF,color:#111111;
    class METHOD,BASE,TWO,THREE heading
    class COUNT,TOKENS method
    class C1,C2,C3 count
    class T1,T2,T3 tokens
```

### Partition granularity

- **Change:** One partition per GPU versus several smaller partitions per GPU. All chunks from a document stay together.
- **Fixed:** The same documents and GPU count.
- **Compare:** Runtime and task imbalance across partition counts for each grouping method.
- **Purpose:** To test whether extra partitions let Spark reduce waiting and whether token balancing still improves runtime.

```mermaid
---
config:
    theme: base
    block:
        padding: 8
---
block-beta
    columns 12
    METHOD["Grouping method"]:3 ONE["One partition per GPU<br/>K = p"]:4 space MANY["Several smaller partitions per GPU<br/>K > p"]:4
    COUNT["Equal document-count grouping"]:3 C1["Runtime and task imbalance"]:4 CV["vs"] C2["Runtime and task imbalance"]:4
    TOKENS["Source-token-balanced grouping"]:3 T1["Runtime and task imbalance"]:4 TV["vs"] T2["Runtime and task imbalance"]:4

    classDef heading fill:#FFFFFF,stroke:#FFFFFF,color:#111111;
    classDef method fill:#DFDFDF,stroke:#FFFFFF,color:#111111;
    classDef count fill:#FAE100,stroke:#FFFFFF,color:#111111;
    classDef tokens fill:#FED34C,stroke:#FFFFFF,color:#111111;
    class METHOD,ONE,MANY,CV,TV heading
    class COUNT,TOKENS method
    class C1,C2 count
    class T1,T2 tokens
```
### Document-level versus independent chunk scheduling

- **Change:** Whole-document assignment versus independent chunk assignment.
- **Fixed:** The same documents and chunks, with GPU and partition counts unchanged.
- **Compare:** Complete-job time and worker tails for chunk scheduling versus each whole-document grouping method.
- **Purpose:** To test whether chunk scheduling improves on token balancing after including its extra overhead.

Each pair retains its own A or B whole-document assignment for merge placement.
The independent-chunk treatment adds a chunk stage and ordered regrouping before
merging. This compares execution policies, including their stage and shuffle
costs; it is not a comparison of two document-placement policies alone.
See the [execution-policy guide](guides/independent-chunks.md) for the controls.

```mermaid
---
config:
    theme: base
    block:
        padding: 8
---
block-beta
    columns 12
    H0["Comparison"]:2 H1["Whole-document grouping"]:5 space H2["Chunk scheduling"]:4
    MAIN["Policy B"]:2 BAL["Token-balanced whole documents"]:5 V1["vs"] CH1["Independent chunks<br/>B merge placement"]:4
    REF["Policy A"]:2 COUNT["Equal document-count grouping"]:5 V2["vs"] CH2["Independent chunks<br/>A merge placement"]:4

    classDef heading fill:#FFFFFF,stroke:#FFFFFF,color:#111111;
    classDef label fill:#DFDFDF,stroke:#FFFFFF,color:#111111;
    classDef balanced fill:#FED34C,stroke:#FFFFFF,color:#111111;
    classDef count fill:#FAE100,stroke:#FFFFFF,color:#111111;
    classDef chunks fill:#FF9800,stroke:#FFFFFF,color:#111111;
    class H0,H1,H2,V1,V2 heading
    class MAIN,REF label
    class BAL balanced
    class COUNT count
    class CH1,CH2 chunks
```

#### Assigning chunks to partitions

```mermaid
---
config:
    theme: base
    block:
        padding: 4
---
block-beta
    columns 7
    DOC["Document-level scheduling: keep each document together"]:7
    DP1["Partition 1"]:4 DA1["A1"] space:2
    DP2["Partition 2"]:4 DB1["B1"] DB2["B2"] space
    DP3["Partition 3"]:4 DC1["C1"] DC2["C2"] DC3["C3"]
    space:7
    CHUNK["Independent chunk scheduling: distribute chunks across partitions"]:7
    CP1["Partition 1"]:4 CA1["A1"] CC1["C1"] space
    CP2["Partition 2"]:4 CB1["B1"] CC2["C2"] space
    CP3["Partition 3"]:4 CB2["B2"] CC3["C3"] space

    classDef heading fill:#FFFFFF,stroke:#FFFFFF,color:#111111;
    classDef label fill:#FFFFFF,stroke:#FFFFFF,color:#111111;
    classDef docA fill:#FAE100,stroke:#FFFFFF,stroke-width:2px,color:#111111;
    classDef docB fill:#FF9800,stroke:#FFFFFF,stroke-width:2px,color:#111111;
    classDef docC fill:#EF9BAA,stroke:#FFFFFF,stroke-width:2px,color:#111111;
    class DOC,CHUNK heading
    class DP1,DP2,DP3,CP1,CP2,CP3 label
    class DA1,CA1 docA
    class DB1,DB2,CB1,CB2 docB
    class DC1,DC2,DC3,CC1,CC2,CC3 docC
```

### Balancing cost versus time saved

- **Change:** Document count increases while the mix of short and long documents stays similar.
- **Fixed:** 3 GPU workers and the same partition count.
- **Compare:** Complete-job time under equal document-count grouping versus source-token-balanced grouping at each size, including preparation costs.
- **Purpose:** To identify the workload sizes where token balancing saves more processing time than its extra preparation costs.

```mermaid
---
config:
    theme: base
    block:
        padding: 8
---
block-beta
    columns 12
    H0["Workload size"]:3 H1["Equal document-count grouping"]:4 space H2["Source-token-balanced grouping"]:4
    SMALL["Small workload<br/>16 documents"]:3 S1["Measure complete-job time"]:4 SV["vs"] S2["Measure complete-job time"]:4
    MEDIUM["Medium workload<br/>32 documents"]:3 M1["Measure complete-job time"]:4 MV["vs"] M2["Measure complete-job time"]:4
    LARGE["Large workload<br/>48 documents"]:3 L1["Measure complete-job time"]:4 LV["vs"] L2["Measure complete-job time"]:4

    classDef heading fill:#FFFFFF,stroke:#FFFFFF,color:#111111;
    classDef workload fill:#DFDFDF,stroke:#FFFFFF,color:#111111;
    classDef count fill:#FAE100,stroke:#FFFFFF,color:#111111;
    classDef tokens fill:#FED34C,stroke:#FFFFFF,color:#111111;
    class H0,H1,H2,SV,MV,LV heading
    class SMALL,MEDIUM,LARGE workload
    class S1,M1,L1 count
    class S2,M2,L2 tokens
```

The [workload-size guide](guides/workload-sizes.md) defines this family and the
separate weak-scaling comparison.

### GPU batching and document grouping

- **Change:** One chunk per inference call versus several independent chunks processed together. Each chunk produces its own summary.
- **Fixed:** The same documents on 3 GPU workers. Partition assignments and chunk boundaries stay fixed within each grouping method.
- **Compare:** Complete-job time across batch sizes for each grouping method, tested separately on similar-length and high-variation document sets.
- **Purpose:** To determine whether GPU batching makes the complete job faster and changes the benefit of token-balanced grouping.

#### Batching on one GPU

```mermaid
---
config:
    theme: base
    block:
        padding: 6
---
block-beta
    columns 8
    SINGLE["Batch size 1: four separate inference calls"]:8
    S1["Call 1"]:2 S2["Call 2"]:2 S3["Call 3"]:2 S4["Call 4"]:2
    A1["Chunk A"]:2 B1["Chunk B"]:2 C1["Chunk C"]:2 D1["Chunk D"]:2
    space:8
    BATCH["Batch size 2: two batched inference calls"]:8
    P1["Call 1: two requests together"]:4 P2["Call 2: two requests together"]:4
    A2["Chunk A"]:2 B2["Chunk B"]:2 C2["Chunk C"]:2 D2["Chunk D"]:2

    classDef heading fill:#FFFFFF,stroke:#FFFFFF,color:#111111;
    classDef call fill:#DFDFDF,stroke:#FFFFFF,stroke-width:2px,color:#111111;
    classDef a fill:#FAE100,stroke:#FFFFFF,stroke-width:2px,color:#111111;
    classDef b fill:#EF9BAA,stroke:#FFFFFF,stroke-width:2px,color:#111111;
    classDef c fill:#FF9800,stroke:#FFFFFF,stroke-width:2px,color:#111111;
    classDef d fill:#FED34C,stroke:#FFFFFF,stroke-width:2px,color:#111111;
    class SINGLE,BATCH heading
    class S1,S2,S3,S4,P1,P2 call
    class A1,A2 a
    class B1,B2 b
    class C1,C2 c
    class D1,D2 d
```

#### Grouping policy and batch size

```mermaid
---
config:
    theme: base
    block:
        padding: 8
---
block-beta
    columns 12
    METHOD["Grouping method"]:3 SINGLE["One chunk per inference call<br/>Batch size = 1"]:4 space BATCH["Several chunks in one inference call<br/>Batch size > 1"]:4
    COUNT["Equal document-count grouping"]:3 C1["Measure complete-job time"]:4 CV["vs"] C2["Measure complete-job time"]:4
    TOKENS["Source-token-balanced grouping"]:3 T1["Measure complete-job time"]:4 TV["vs"] T2["Measure complete-job time"]:4

    classDef heading fill:#FFFFFF,stroke:#FFFFFF,color:#111111;
    classDef method fill:#DFDFDF,stroke:#FFFFFF,color:#111111;
    classDef count fill:#FAE100,stroke:#FFFFFF,color:#111111;
    classDef tokens fill:#FED34C,stroke:#FFFFFF,color:#111111;
    class METHOD,SINGLE,BATCH,CV,TV heading
    class COUNT,TOKENS method
    class C1,C2 count
    class T1,T2 tokens
```
