# Dataset Choice for the Experiments

## Selected dataset

**Primary dataset:** [GovReport](https://huggingface.co/datasets/launch/gov_report)  
**Dataset:** [`launch/gov_report`](https://huggingface.co/datasets/launch/gov_report)  
**Configuration:** `plain_text`  
**Version:** `1.0.1`

We selected GovReport as the primary dataset for the project.

## Why we selected this dataset

Our requirement was to choose a document dataset with enough long documents and suitable document-length variation for the experiments.

GovReport fits this requirement because:

- it was created specifically for long-document summarization;
- it contains **19,466 document-summary pairs** in total, including **17,519 training documents**;
- the reports are paired with agency-written reference summaries;
- the dataset card declares the **Creative Commons Attribution 4.0 (CC BY 4.0)** license;
- it has stable document IDs and a manageable corpus size for reproducible processing;
- it contains substantial natural document-length variation;
- its long-document structure supports experiments on chunk count, workload balance, and distributed inference performance.

During dataset selection, the available character-length statistics for the 17,519 training documents were:

- mean: approximately **52,188 characters**;
- median: approximately **43,534 characters**;
- standard deviation: approximately **40,368 characters**;
- character-length coefficient of variation (**CV**): approximately **0.774**;
- maximum: approximately **1.33 million characters**.

These were character counts, not Qwen token counts. We later measured the full training split with the exact Qwen tokenizer used in the project.

## Tokenizer audit result

These historical notes use exact token slicing, which the measured pipeline
also adopted. The [context note](dataset-context-validation.md) explains the
earlier sentence-aware alternative and the evidence limits of the 300-report
selections.

The Qwen tokenizer audit confirmed:

- **17,519 documents**;
- **178,194,565 total source tokens**;
- mean: **10,171.5 tokens**;
- median: **8,468 tokens**;
- standard deviation: **8,154.6 tokens**;
- token-length CV: **0.802**;
- maximum: **340,773 tokens**;
- **95,822** chunks under the pilot’s exact token-slicing calculation (not the planned sentence-aware chunk count; see [context validation](dataset-context-validation.md));
- **0 malformed records**;
- **0 empty records**;
- **15 exact duplicate source texts beyond the first copy**, using `text_sha256`.

Ten source/reference pairs repeat beyond first copies when both hashes are used.

We also constructed feasibility-only 300-document workloads with the same Government Accountability Office (**GAO**) / Congressional Research Service (**CRS**) composition and closely matched total source-token volume:

| Workload | Documents | Total tokens | CV |
| --- | ---: | ---: | ---: |
| Low | 300 | 3,051,340 | 0.152 |
| Moderate | 300 | 3,029,630 | 0.429 |
| High | 300 | 3,051,739 | 0.806 |

This confirmed that GovReport supports clearly separated low-, moderate-, and high-variability workloads while keeping document count and total source-token volume approximately matched.

GovReport is therefore the dataset selected for the main experiments.

## Alternatives considered

### [`ccdv/arxiv-summarization`](https://huggingface.co/datasets/ccdv/arxiv-summarization)

The arXiv dataset is a strong technical alternative and contains many more documents. We did not select it because:

- the saved dataset card does not provide an explicit dataset-content license declaration;
- the source text is already pre-tokenized and reconstructed with spaces/newlines;
- this preprocessing can affect token counts and formatting;
- the available length statistics were only partial and were not measured with our final tokenizer.

### [BIGPATENT](https://huggingface.co/datasets/NortheasternUniversity/big_patent)

BIGPATENT is much larger and also provides natural document-length variation. We kept it as a documented fallback during dataset selection because its larger pool provided an alternative if GovReport failed the tokenizer and workload-feasibility checks.

GovReport passed those checks, so BIGPATENT is not required for the current experiment design.

## Sources and references

1. **GovReport dataset card / official Hugging Face release**  
   https://huggingface.co/datasets/launch/gov_report

2. **Huang et al., “Efficient Attentions for Long Document Summarization,” NAACL 2021**  
   https://aclanthology.org/2021.naacl-main.112/  
   DOI: https://doi.org/10.18653/v1/2021.naacl-main.112

3. **BIGPATENT dataset card**  
   https://huggingface.co/datasets/NortheasternUniversity/big_patent

4. **Sharma, Li, and Wang, “BIGPATENT: A Large-Scale Dataset for Abstractive and Coherent Summarization”**  
   https://arxiv.org/abs/1906.03741

5. **Professor-referenced arXiv summarization dataset**  
   https://huggingface.co/datasets/ccdv/arxiv-summarization

The final Qwen-token distribution, CV values, chunk counts, and matched-workload feasibility are our project measurements and are documented in `dataset-context-validation.md`.
