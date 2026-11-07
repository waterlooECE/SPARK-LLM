# Nebula input-shape study

This is Study 9's separate one-GPU definition. It uses the unchanged 500-report
natural manifest, Qwen2.5-1.5B-Instruct and K=12. The
[specification](input-shape.toml) declares eleven matched shapes, three timing
repetitions and 45 required output pairs. Its
[analysis protocol](analysis.json) keeps the hardware scope and generated work
with the timing comparisons.

The [base configuration](../../nebula.toml) preserves the FP16 inference protocol
and declares a separate Blackwell runtime. PyTorch 2.7.1's CUDA 12.8 wheel is
listed in the [official installation matrix](https://pytorch.org/get-started/previous-versions/).
Real GPU compatibility and capacity require their admission checks.

Admission uses the declared 24-report calibration manifest, disjoint from the
500 evaluation reports, for validation pilots. Maximum-shape capacity diagnostics
use synthetic tokens and force the output cap. Neither supplies benchmark
results. The pilots verify complete execution under the declared controls.

Follow the [Nebula workflow](../../../docs/guides/reproducing-experiments.md#run-study-9-on-nebula).
`prepare --local-only` freezes inputs and registers the instance without SSH
or server installation.
The catalog supplies the group SSH alias and server paths, preserving the
personal `.env` and Ecetesla settings. The SSH alias supplies each teammate's
identity. Direct Spark submission is disabled for this queued preset; use the
[Nebula queue contract](../../../docs/cluster.md#nebula) for its execution rules.

## Optional 7B comparison

The `nebula-input-shape-7b` preset uses a separate
[specification](input-shape-7b.toml) and [base configuration](../../nebula-7b.toml).
It retains the same eleven candidate shapes and generation controls. Its
[recounted inputs](../../workloads/qwen-7b/README.md) preserve the original source
IDs and order, with a separate tokenizer identity. Each campaign has its own
scalar baseline and required output pairs; do not import 1.5B timings or capacity
proofs as 7B controls.

The model revision is pinned to
[`a09a35458c702b33eeacc393d103063234e8bc28`](https://huggingface.co/Qwen/Qwen2.5-7B-Instruct/tree/a09a35458c702b33eeacc393d103063234e8bc28).
The declared 32,768-token context matches its
[model configuration](https://huggingface.co/Qwen/Qwen2.5-7B-Instruct/blob/a09a35458c702b33eeacc393d103063234e8bc28/config.json).
Local freezing does not establish GPU readiness. Validate exact padded capacity
before selecting the measured matrix. Compare batching gains within each model;
the model change does not isolate parameter count alone.

The [CPU batch-supply screen](../../../docs/guides/calibration.md#check-batch-supply-on-cpu)
can check wider candidate widths under the same FIFO policy without contacting
the server. The matched eleven-condition specification remains unchanged;
wider GPU probes require their own compatible capacity evidence.
