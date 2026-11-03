# Spark Graphics Processing Unit (GPU) and Large Language Model (LLM) Feasibility Validation

## Purpose

We validated two proposal feasibility requirements:

1. Qwen2.5-1.5B-Instruct fits the available RTX 3070 8 GiB graphics processing units (GPUs).
2. Spark workers can execute real large language model (LLM) inference on all three GPU nodes.

This is a feasibility check only.

**Evidence context, November 2, 2026.** The tables below preserve historical
pilot notes. Original generation outputs, timers and allocator records for these
exact September measurements were not recovered in the local sources checked.
The screenshot shows registered workers and a finished named Spark application;
it does not establish the reported token counts, generation time, memory peaks
or output quality. Later [retained benchmark evidence](../../../evidence/README.md)
supports the implemented system independently of these historical values.

## Hardware

Three comparable GPU workers were used:

| Host | GPU | Video memory (VRAM) |
| --- | --- | ---: |
| ecetesla1 | NVIDIA GeForce RTX 3070 | 8192 MiB |
| ecetesla2 | NVIDIA GeForce RTX 3070 | 8192 MiB |
| ecetesla4 | NVIDIA GeForce RTX 3070 | 8192 MiB |

## Model

- Model: `Qwen/Qwen2.5-1.5B-Instruct`
- Revision: `989aa7980e4cf806f80c7fef2b1adb7bc71aa306`
- Precision: 16-bit floating point (FP16)
- PyTorch: `2.6.0+cu124`
- Transformers: `4.49.0`
- Quantization: none
- Central processing unit (CPU) offload: none

## Single-GPU GovReport Test

A real GovReport document was loaded from the pinned dataset revision:

- Dataset: `launch/gov_report`
- Config: `plain_text`
- Revision: `32feeaede49fed993aef070bc4da09263fd0429a`
- Document: `GAO_GAO-06-1085`

The full document contained 11,483 Qwen tokens.

A 2,048-source-token chunk was summarized with a maximum generation budget of 256 tokens.

Results:

| Metric | Result |
| --- | ---: |
| Source chunk tokens | 2048 |
| Total model input tokens | 2096 |
| Generated tokens | 182 |
| Runtime | 3.169 s |
| Peak allocated GPU memory | 3.110 GiB |
| Peak reserved GPU memory | 3.236 GiB |
| GPU capacity | 8 GiB |

The model produced a coherent summary and completed without an out-of-memory (OOM) error, quantization, or CPU offload.

**Conclusion:** Qwen2.5-1.5B-Instruct comfortably fits one RTX 3070 for the proposed approximately 2K-token source chunks.

## Three-Worker Spark LLM Test

Spark configuration:

- Spark: 4.0.1
- Master: `spark://ecetesla1.uwaterloo.ca:17377`
- 3 executors
- 1 executor core per worker
- `spark.executor.resource.gpu.amount=1`
- `spark.task.resource.gpu.amount=1`
- one GPU-backed task per executor


### Three-Worker Inference Result

All three Spark executors registered successfully, and Spark scheduled one GPU-backed LLM task on each worker concurrently.

| Host | Spark GPU universally unique identifier (UUID) | NVIDIA CUDA device | Peak reserved VRAM |
| --- | --- | --- | ---: |
| `ecetesla1` | `GPU-841e45a9-9dfd-4f2b-beb9-4fcca4f0c57f` | NVIDIA GeForce RTX 3070 | 3.084 GiB |
| `ecetesla2` | `GPU-d00dd644-76e0-7092-a76f-db22479362de` | NVIDIA GeForce RTX 3070 | 3.084 GiB |
| `ecetesla4` | `GPU-01fc3472-4856-01fb-0d1d-dd85396dfb17` | NVIDIA GeForce RTX 3070 | 3.084 GiB |

Each task successfully loaded the pinned Qwen2.5-1.5B-Instruct model, executed CUDA inference, and produced valid generated text.


This confirms that real LLM inference can execute through Spark on all three available GPU workers.

### Spark Master User Interface (UI)

The Spark Master UI after the successful validation run shows all three GPU workers alive and the completed `spark_qwen_smoke.py` application using three cores and one GPU resource per executor.

![Spark Master UI showing three GPU workers and completed Qwen smoke test](images/spark-qwen-smoke-ui.webp)

The successful run is application `app-20260926065843-0002`. The UI shows three alive workers and three GPU resources. The application is listed as `FINISHED` with `1 gpu` per executor.
