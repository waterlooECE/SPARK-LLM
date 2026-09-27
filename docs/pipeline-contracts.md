# Pipeline Contracts

Pipeline stages exchange the Python record types defined below. Developer-local temporary files are not part of these interfaces.

## Shared records

The canonical records are defined in:

`src/spark_llm_summarization/models.py`

### `Document`

Produced by the GovReport loader (#8).

Fields:

- `document_id`: stable source-document identifier;
- `source`: source collection, such as GAO or CRS;
- `text`: source document text;
- `reference_summary`: reference summary from GovReport.

### `TokenizedDocument`

Produced by Qwen tokenization (#10).

Fields:

- `document_id`;
- `token_ids`: complete, untruncated source-token sequence.

`token_count` is derived from `len(token_ids)`.

### `Chunk`

Produced by chunking (#11), with identity requirements defined by #12.

Fields:

- `document_id`;
- `chunk_id`: zero-based position within the source document;
- `token_ids`: consecutive source tokens for the chunk.

`token_count` is derived from `len(token_ids)`.

### `PartitionAssignment`

Produced by the partitioning policies (#13/#14/#15).

Fields:

- `document_id`;
- `partition_id`;
- `source_token_count`.

The assignment is independent of Spark task completion order and is reused across controlled experiment runs.

### `ChunkSummary`

Produced by chunk inference (#17).

Fields:

- `document_id`;
- `chunk_id`;
- `summary`.

`document_id` and `chunk_id` are preserved for regrouping after distributed execution.

### `DocumentSummary`

Produced by the merge stage (#18).

Fields:

- `document_id`;
- `summary`.

## Stage handoff

```text
GovReport loader (#8)
        |
        v
     Document
        |
        v
Qwen tokenizer (#10)
        |
        v
 TokenizedDocument
      /       \
     /         \
    v           v
Chunking      Partitioning
(#11/#12)     (#13/#14/#15)
    |           |
    v           v
  Chunk    PartitionAssignment
    |
    v
Qwen inference (#17)
    |
    v
ChunkSummary
    |
    v
Merge (#18)
    |
    v
DocumentSummary
```

Partition assignment and chunk creation are separate contracts. The execution pipeline combines them according to the selected scheduling mode.

## Development rules

- Shared stage inputs and outputs use the canonical records above.
- Do not use developer-specific `/tmp` files as interfaces between implementation tasks.
- Small deterministic test fixtures belong under `tests/fixtures/`.
- Unit tests must not require the three-node GPU cluster unless they test distributed or GPU-specific behavior.
- Until an upstream implementation is merged, downstream tasks use synthetic instances of the corresponding canonical record.
- After an upstream implementation is merged, downstream work imports the merged project module. Do not copy implementation code or generated outputs between tasks.
- Experiment results and run metadata are handled separately from these implementation contracts.
