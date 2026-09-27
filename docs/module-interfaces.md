# Pipeline Module Interfaces

## Module map

| Issue | Module | Public boundary |
|---|---|---|
| #8 | `data/govreport.py` | `load_govreport(...) -> list[Document]` |
| #10 | `tokenization.py` | `QwenTokenizer` |
| #11/#12 | `chunking.py` | `chunk_document(...) -> tuple[Chunk, ...]` |
| #13 | `partitioning/equal_count.py` | `assign_equal_count(...)` |
| #14 | `partitioning/token_balanced.py` | `assign_token_balanced(...)` |
| #17 | `inference.py` | `QwenSummarizer` / `TextSummarizer` |
| #18 | `merge.py` | `merge_chunk_summaries(...)` |
| integration | `pipeline.py` | `run_pipeline()` |

## Parallel-development boundaries

### #8 GovReport loader

Produces canonical `Document` records. Downstream modules do not depend on the Hugging Face dataset's internal row representation.

### #10 Qwen tokenization

`QwenTokenizer` owns tokenizer loading and reuse. `tokenize_text` returns the complete token sequence without truncation. `tokenize_document` produces the canonical `TokenizedDocument`.

### #11/#12 Chunking and identity

`chunk_document` consumes `TokenizedDocument` and emits ordered `Chunk` records. The implementation defines deterministic chunk boundaries and zero-based chunk identity.

### #13/#14 Partitioning

Both policies consume the same `TokenizedDocument` input type and return `PartitionAssignment` records.

The equal-count baseline records `source_token_count` as output metadata but does not use token length to determine assignment.

The token-balanced policy uses source-token count as the balancing weight.

The policies are implemented and reviewed in separate modules.

### #17 Persistent Qwen inference

`QwenSummarizer` is the model-inference boundary. One instance represents one loaded, reusable model instance.

`summarize_chunk` preserves `document_id` and `chunk_id`.

`TextSummarizer` is the minimal interface required by the merge module.

### #18 Multi-step merge

`merge_chunk_summaries` receives a `TextSummarizer` and a token-counting function as arguments.

Merge unit tests use fake summarizers until #17 is integrated. Integrated execution passes the persistent Qwen summarizer and shared tokenizer.

## Integration rule

Feature modules must not depend on developer-specific files, paths, caches, or temporary experiment outputs.

The integration layer composes implementations through these public interfaces. Until an upstream implementation is merged, downstream issue branches use synthetic instances of the canonical record types.
