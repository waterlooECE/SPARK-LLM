# Nebula input-shape study

This is Study 9's separate one-GPU definition. It uses the unchanged 500-report
natural manifest, Qwen2.5-1.5B-Instruct and K=12. The
[specification](input-shape.toml) declares eleven matched shapes, three timing
repetitions and 45 required output pairs. Its
[analysis protocol](analysis.json) keeps the hardware scope and generated work
with the timing comparisons.

Fresh preparations for both models use the selected 1,024-token output cap,
natural EOS and a 31,687-token merge-source ceiling within the 32,768-token
context. Earlier frozen 256-token campaigns retain their original controls.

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

## Output-budget screen

[output-budget.json](output-budget.json) defines a separate calibration screen:
both models, output limits 256/512 and shapes 2,048×1, 2,048×15 and 30,720×1.
Its explicit 32,000-token merge-source ceiling preserves that screen's controls.
Each of its twelve conditions processes the same 24 disjoint calibration
reports once. Prompts, FIFO admission and scalar merges stay fixed. Output
limits apply to both chunk and merge calls.

Preparation resolves worker Python and model-cache paths from the recipe's
`deployment_preset` in the [study catalog](../../studies.toml), using the same
binding as the study CLI. It leaves the template configurations unchanged.
The server checks executable and cache paths before submitting GPU work.

`scripts/check_output_budget.py` prepares separate frozen campaigns, runs them
through `gpu-submit` and collects verified result archives. Its `prepare`,
`run` and `collect` subcommands describe their arguments with `--help`.
Fresh full/padded capacity and longest-merge checks precede each model/budget
group. A failure stops the controller without an automatic retry or fallback.

The study retains original attempts under `groups/`, capacity evidence under
`capacity/`, and ROUGE/ending screens under `analysis/`. Each completed result
gets a checksum-verified archive under `bundles/`. The collector restores these
paths locally; server execution continues independently if the Mac disconnects.
Collection may overlap later pilots, so their single timings are descriptive
calibration measurements, not repeated benchmark evidence. Source inspection
remains necessary for factual support and coverage. The screen neither selects
a budget automatically nor starts the 500-report benchmarks.

The separate [1,024-token recipe](output-budget-1024.json) uses the same reports
and three shapes for both models, giving six additional pilots. It sets the
merge-source ceiling to 31,687 tokens: with the pinned 57-token merge wrapper
and 1,024-token output allowance, the request fits the 32,768-token context.
Actual-input preparation and fresh forced-output capacity checks verify this
binding. The changed output budget also changes the merge fan-in, so comparison
with the earlier screen describes the complete configuration rather than an
isolated decoder-speed effect. Existing 256/512-token records stay unchanged.

The [completed comparison](../../../evidence/nebula-output-budget/README.md)
selects a common 1,024-token cap for new two-model cohorts, with the
31,687-token merge-source ceiling. The benchmark presets use these controls
when preparing a new instance. Capacity and pilot evidence apply to their
exact frozen settings. The offline `compare` subcommand verifies collected
screens and writes a new compact comparison without rerunning inference.

## Optional 32B calibration

The [32B recipe](qwen-32b-calibration.json) uses the same three calibration
shapes and 1,024-token budget with one model group. Its
[configuration](../../nebula-32b.toml) pins Qwen2.5-32B-Instruct to revision
`5ede1c97bbab6ce5cda5812749b4c0bdf79b18dd`, preserving the other 7B controls.
The [input preparation procedure](../../workloads/qwen-32b/README.md) recounts
the fixed sources and freezes three 24-report pilots locally. This recipe is
separate from the two-model benchmark sequence.

The separate `run_nebula_followup.py` coordinator can wait for the two-model
sequence. Its saved plan binds the predecessor operation and frozen screen.
It requires both successful 33-run workflows, their checkpoint receipts and
full audits before accessing model assets. Account quota, filesystem space and
available RAM gate every download. Insufficient or unreadable resources leave
it waiting; existing results and caches are retained. RAM reserves are screening
estimates, not measured loading capacity.

After verified downloads, the existing screen runner submits two capacity jobs
through `gpu-submit`, covering full/padded short batches through width 15,
30,720-token scalar chunks and the longest merge. The three 24-report pilots
follow only after capacity passes. Failures remain available for review without
automatic reductions or retries. This coordinator does not launch a 33-run
benchmark or enable cloud uploads.
