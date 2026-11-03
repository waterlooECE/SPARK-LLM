# Feasibility Pilot Summary

**Evidence context, November 2, 2026.** This summary preserves the earlier
feasibility notes. Primary measurements for the September GPU values and exact
300-report selections were not recovered locally; see the
[GPU evidence qualification](spark-gpu-llm-validation.md#purpose) and
[dataset context note](dataset-context-validation.md). The measured pipeline
adopted exact token slicing. The [publication evidence map](../../report/evidence-map.md)
links the later retained benchmark records, independently of these pilot claims.

## Goal

We checked that the proposed Spark + graphics processing unit (GPU) + large language model (LLM) long-document summarization study is technically feasible before building the full experimental pipeline.

## Completed

- **Hardware:** We confirmed three comparable NVIDIA RTX 3070 8 GiB GPUs on `ecetesla1`, `ecetesla2`, and `ecetesla4`.
- **Model:** We selected `Qwen/Qwen2.5-1.5B-Instruct` and verified 16-bit floating-point (FP16) inference on an RTX 3070 without quantization or central processing unit (CPU) offloading.
- **Representative inference:** We summarized a real 2,048-token GovReport chunk; peak reserved video memory (VRAM) was 3.236 GiB.
- **Spark + LLM:** We ran real Qwen inference concurrently on all three Spark GPU workers.
- **Dataset:** We selected GovReport and tokenized all 17,519 training documents with the exact Qwen tokenizer; the token-length coefficient of variation (CV) was 0.802.
- **Workload feasibility:** We constructed feasibility-only 300-document low-, moderate-, and high-variability workloads with CVs of 0.152, 0.429, and 0.806 while keeping source composition and total token volume closely matched.
- **Context feasibility:** Under the pilot’s exact token-slicing and summary-length assumptions, 17,518 of 17,519 documents fit the one-shot merge estimate. The remaining document fits the multi-step design by calculation. Recheck these estimates with sentence-aware chunks and exact assembled requests before measured experiments; see [context validation](dataset-context-validation.md).

## Outcome

All proposal feasibility-pilot requirements are satisfied.

## Detailed Evidence

- [Spark GPU and LLM validation](spark-gpu-llm-validation.md)
- [Dataset and context validation](dataset-context-validation.md)
- [Model choice](model-choice.md)
- [Dataset choice](dataset-choice.md)
