# Feasibility Pilot Summary

## Goal

We checked that the proposed Spark + graphics processing unit (GPU) + large language model (LLM) long-document summarization study is technically feasible before building the full experimental pipeline.

## Completed

- **Hardware:** We confirmed three comparable NVIDIA RTX 3070 8 GiB GPUs on `ecetesla1`, `ecetesla2`, and `ecetesla4`.
- **Model:** We selected `Qwen/Qwen2.5-1.5B-Instruct` and verified 16-bit floating-point (FP16) inference on an RTX 3070 without quantization or central processing unit (CPU) offloading.
- **Representative inference:** We summarized a real 2,048-token GovReport chunk; peak reserved video memory (VRAM) was 3.236 GiB.
- **Spark + LLM:** We ran real Qwen inference concurrently on all three Spark GPU workers.
- **Dataset:** We selected GovReport and tokenized all 17,519 training documents with the exact Qwen tokenizer; the token-length coefficient of variation (CV) was 0.802.
- **Workload feasibility:** We constructed feasibility-only 300-document low-, moderate-, and high-variability workloads with CVs of 0.152, 0.429, and 0.806 while keeping source composition and total token volume closely matched.
- **Context feasibility:** 17,518 of 17,519 documents fit the conservative one-shot merge bound. The remaining document requires the fixed multi-step merge design, which fits the context budget by calculation without truncation.

## Outcome

All proposal feasibility-pilot requirements are satisfied.

The next phase in the project work plan is **pipeline implementation**: fixed-size chunking, chunk summarization, deterministic merging, partitioning policies, and measurement instrumentation.

## Detailed Evidence

- [Spark GPU and LLM validation](spark-gpu-llm-validation.md)
- [Dataset and context validation](dataset-context-validation.md)
- [Model choice](model-choice.md)
- [Dataset choice](dataset-choice.md)
