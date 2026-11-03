# Dataset and Context Feasibility Validation

**Evidence context, November 2, 2026.** These notes preserve the feasibility
design. The measured implementation adopted exact token slicing rather than the
sentence-aware alternative mentioned below; see the
[consolidated proposal](../proposal.md#3-experimental-system) and
[completed-study evidence map](../../report/evidence-map.md). The saved
record-level corpus index supports the aggregate token and chunk arithmetic.
Exact ID/length lists for the historical 300-report selections were not
recovered locally, so their table remains a documented historical observation.

## Purpose

We validated the remaining feasibility-pilot requirements for the proposal:

1. GovReport has enough natural document-length variation to support low-, moderate-, and high-heterogeneity workloads.
2. The selected 2,048-token chunking and merge strategy can stay within the model context budget without silent truncation.

This is a feasibility check only. The workloads below are not the final experimental workloads. Chunk counts below use exact token slicing (`ceil(source_tokens / 2048)`), not sentence-aware packing. Preserve these pilot results as such; the planned sentence-aware baseline may create more chunks and requires a new chunk-count and merge-feasibility check on its frozen manifest.

## Fixed Inputs

- Dataset: `launch/gov_report`
- Configuration: `plain_text`
- Dataset revision: `32feeaede49fed993aef070bc4da09263fd0429a`
- Tokenizer: `Qwen/Qwen2.5-1.5B-Instruct`
- Tokenizer revision: `989aa7980e4cf806f80c7fef2b1adb7bc71aa306`
- Source chunk size: 2,048 tokens
- Maximum chunk-summary length: 256 tokens
- Conservative merge context budget: 32,768 tokens

## GovReport Token Audit

The complete 17,519-document training split was tokenized with the exact Qwen tokenizer.

| Metric | Result |
| --- | ---: |
| Documents | 17,519 |
| Total source tokens | 178,194,565 |
| Mean tokens/document | 10,171.5 |
| Median tokens/document | 8,468 |
| Standard deviation | 8,154.6 |
| Token-length coefficient of variation (CV) | 0.802 |
| Minimum | 22 |
| Maximum | 340,773 |
| Total 2,048-token chunks | 95,822 |
| Mean chunks/document | 5.47 |
| Maximum chunks/document | 167 |
| Malformed records | 0 |
| Empty records | 0 |
| Exact duplicate source texts beyond the first copy | 15 |

Duplicate identity here uses `text_sha256`. The same index has ten repeated
source/reference pairs beyond first copies when both hashes define identity.

Token-length percentiles:

| Percentile | Tokens |
| --- | ---: |
| p10 | 3,507 |
| p25 | 5,267 |
| p50 | 8,468 |
| p75 | 12,735 |
| p90 | 17,999 |
| p95 | 22,761 |
| p99 | 39,513 |

Documents above selected thresholds:

| Threshold | Documents above threshold |
| --- | ---: |
| 2,048 | 17,242 |
| 4,096 | 14,914 |
| 8,192 | 9,112 |
| 16,384 | 2,306 |
| 32,768 | 305 |

**Conclusion:** GovReport contains substantial natural document-length variation and enough long documents for the planned heterogeneity experiments.

## Matched Workload Feasibility

A feasibility-only construction used 300 unchanged documents per workload while preserving the same source composition:

- 188 Government Accountability Office (GAO) documents;
- 112 Congressional Research Service (CRS) documents.

The target total source-token volume was approximately 3.05 million tokens per workload.

| Workload | Documents | GAO / CRS | Total tokens | Difference from target | CV | Min tokens | Max tokens |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| Low | 300 | 188 / 112 | 3,051,340 | -0.004% | 0.152 | 7,517 | 12,991 |
| Moderate | 300 | 188 / 112 | 3,029,630 | -0.715% | 0.429 | 3,525 | 19,815 |
| High | 300 | 188 / 112 | 3,051,739 | +0.009% | 0.806 | 437 | 38,341 |

The three workloads have the same document count and source composition, closely matched total source-token volume, and clearly separated document-length variability.

**Conclusion:** GovReport can support the planned low-, moderate-, and high-heterogeneity workload design. Main experiments use a fixed workload size and versioned manifests.

## Context and Merge Feasibility

For the conservative context check we used:

- model context budget: 32,768 tokens;
- merge prompt/chat overhead allowance: 512 tokens;
- maximum generated merge-summary length: 256 tokens;
- usable input budget for chunk summaries: 32,000 tokens.

The pilot arithmetic allows 125 summaries at 256 tokens each before accounting for separators and retokenization of the joined text. This is an estimate, not a runtime admission rule: validate the exact joined text, prompt/chat template, and reserved output allowance against the configured context limit.

Results across all 17,519 documents:

| Metric | Result |
| --- | ---: |
| Documents fitting one-shot merge | 17,518 |
| Documents requiring multi-step merge | 1 |
| Percentage requiring multi-step merge | 0.0057% |
| Maximum chunks in one document | 167 |
| Maximum worst-case merge input | 42,752 tokens |

The only document exceeding the conservative one-shot merge budget is:

| Document | Source tokens | Chunks | Worst-case merge tokens |
| --- | ---: | ---: | ---: |
| `GAO_OGC-94-33` | 340,773 | 167 | 42,752 |

### Fixed Multi-Step Merge Rule


If all chunk summaries do not fit within a single merge request, we will:

1. preserve the original chunk-summary order;
2. split the summaries into ordered groups that fit within the merge-input budget;
3. summarize each group using the same fixed maximum intermediate-summary length;
4. repeat this process until the remaining summaries fit within a single final merge request;
5. ensure that no input is silently truncated.

We will apply the same merge rule consistently across all experiments.


**Conclusion:** Under the pilot token-slicing and summary-length assumptions, almost all GovReport documents fit the one-shot merge estimate and the remaining document fits the multi-step design by calculation. Recheck these counts for sentence-aware chunks and exact assembled merge requests before measured experiments.

## Result

The remaining proposal feasibility requirements are validated:

- [x] GovReport has enough long documents and natural length variation.
- [x] Low-, moderate-, and high-variability workloads can be constructed while approximately matching document count and total source-token volume.
- [x] 2,048-token source chunks fit the selected inference configuration.
- [x] Final merging fits the conservative context budget for 17,518 / 17,519 documents.
- [x] The fixed multi-step merge rule is sufficient by calculation for the remaining outlier without truncation.

