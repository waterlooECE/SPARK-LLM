# Large Language Model Choice for the Feasibility Pilot

## Selected model

**Primary model:** [`Qwen/Qwen2.5-1.5B-Instruct`](https://huggingface.co/Qwen/Qwen2.5-1.5B-Instruct)

We selected Qwen2.5-1.5B-Instruct for the available **NVIDIA RTX 3070 with 8 GiB of video memory (VRAM)** and for the required long-document summarization workflow.

## Selection basis

The main requirement was to choose a large language model (**LLM**) that can run reliably on the available GPU memory.

Qwen2.5-1.5B-Instruct was selected because:

- it has approximately **1.54 billion parameters**;
- its 16-bit floating-point (**FP16**) weights were estimated at approximately **2.88 GiB**;
- its grouped-query attention configuration gives it a relatively small key-value (**KV**) cache footprint;
- it provides substantially more memory headroom on an 8 GiB RTX 3070 than the 3-billion-parameter alternatives considered;
- it can run without quantization or central processing unit (**CPU**) offloading in our tested configuration;
- it has a documented **32,768-token context window**, which is sufficient for our 2,048-token chunking and fixed multi-step merge design;
- it is available under the **Apache-2.0** license and integrates with Hugging Face Transformers.

## Alternatives considered

### [SmolLM2-1.7B-Instruct](https://huggingface.co/HuggingFaceTB/SmolLM2-1.7B-Instruct)

SmolLM2-1.7B-Instruct was considered as a fallback. Its estimated KV-cache footprint is larger than Qwen2.5-1.5B-Instruct for the same request size.

### [Llama-3.2-1B-Instruct](https://huggingface.co/meta-llama/Llama-3.2-1B-Instruct)

Llama-3.2-1B-Instruct was also considered. Its estimated memory footprint is lower, but its access and license conditions are less straightforward for this project.

### 3-billion-parameter models

Qwen2.5-3B-Instruct and Llama-3.2-3B-Instruct were not selected because their FP16 weights alone are close to 6 GiB, leaving much less memory for the KV cache, activations, CUDA allocations, and generation.

## Validated pilot configuration

The following configuration and values are historical pilot notes. Original
timing, output and memory records for those exact measurements were not
recovered locally, so the output-quality description cannot be reassessed.
The [pilot evidence qualification](spark-gpu-llm-validation.md#purpose) and
[retained later evidence](../../../evidence/README.md) distinguish these notes
from auditable measurements of the implemented system.

The feasibility pilot used:

- model: `Qwen/Qwen2.5-1.5B-Instruct`;
- revision: `989aa7980e4cf806f80c7fef2b1adb7bc71aa306`;
- precision: **FP16**;
- batch size: **1**;
- no CPU offloading;
- no quantization;
- source chunk size: **2,048 tokens**;
- maximum generated tokens: **256**.

A representative GovReport test used 2,048 source tokens and 2,096 total input tokens. The model generated 182 tokens in 3.169 seconds.

Peak GPU memory was:

- **3.110 GiB allocated**;
- **3.236 GiB reserved**;
- **8 GiB available** on the RTX 3070.

The request completed without a CUDA out-of-memory error, quantization, or CPU offloading, and the generated summary was coherent.

The three-worker Spark validation also ran real Qwen inference on `ecetesla1`, `ecetesla2`, and `ecetesla4`, with **3.084 GiB peak reserved VRAM per worker**.

We therefore selected Qwen2.5-1.5B-Instruct for the project.

The final pipeline design keeps one model replica loaded per GPU worker. The feasibility smoke test confirmed model loading and inference on each Spark worker.

## Sources and references

1. **Official Qwen2.5-1.5B-Instruct model card**  
   https://huggingface.co/Qwen/Qwen2.5-1.5B-Instruct

2. **Official Qwen2.5-1.5B-Instruct configuration**  
   https://huggingface.co/Qwen/Qwen2.5-1.5B-Instruct/blob/main/config.json

3. **Qwen2.5 Technical Report**  
   https://arxiv.org/abs/2412.15115

4. **Pinned model revision used in the project**  
   https://huggingface.co/Qwen/Qwen2.5-1.5B-Instruct/tree/989aa7980e4cf806f80c7fef2b1adb7bc71aa306

The earlier FP16 weight and KV-cache estimates were project engineering calculations derived from the official model configuration. The measured RTX 3070 results are documented in `spark-gpu-llm-validation.md`.
