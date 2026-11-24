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

## Fixed document-window follow-up

The [document-window specification](document-window.toml) compares fixed windows
of 2, 4, 8 and 42 reports with Qwen2.5-1.5B, 2,048-token chunks, width 15 and
the 1,024-token output cap. The same 500 reports keep their twelve token-balanced
Spark partitions. The largest partition holds 42 reports, so that setting batches
chunks across each entire partition before scalar merges. The chunk batch limit
stays at 15 for all four settings.

Three fresh timings per setting give twelve benchmark jobs and nine same-round
output pairs with the two-report baseline. The [analysis plan](document-window-analysis.json)
defines job time, batch fill, generated work, memory, merge wait and summary
checks. A separate disjoint calibration pilot for each setting precedes the
benchmark along with capacity and actual-input checks.

The 24 calibration reports occupy at most three reports per partition, so the
pilots check execution and output coverage on a small input. The separate
capacity diagnostic tests full and padded width-15 tensors. The benchmark
measures memory and merge wait with the full report windows.

Freeze locally with `./scripts/study prepare nebula-document-window --local-only`.
Use the [Nebula workflow](../../../docs/guides/reproducing-experiments.md#run-study-9-on-nebula)
for later installation, admission and measurement.

## Streaming report follow-up

The [streaming specification](document-streaming.toml) uses Qwen2.5-1.5B on the
same 500 reports and twelve Spark partitions. Each partition yields 2,048-token
chunks in report order and fills GPU batches of up to 15 across report
boundaries. When a batch returns, the worker runs the scalar merges for each
report whose source chunks are complete. The next chunk batch then continues
from the same stream. The final batch of each partition can be partial.

The campaign runs the streaming condition three times. It uses the three saved
width-15 timings and the shared fixed-window output as the
[historical baseline](../../../evidence/nebula-streaming-baseline/reference.json).
The [analysis plan](document-streaming-analysis.json) defines the timing, batch
fill, memory and output measurements. Use
`./scripts/study prepare nebula-document-streaming --local-only` to freeze the
inputs and [the Nebula workflow](../../../docs/guides/reproducing-experiments.md#run-study-9-on-nebula)
for queued admission and measurement.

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

## 14B calibration fallback

The [14B recipe](qwen-14b-calibration.json) uses the same three calibration
shapes and 24 disjoint reports as the 32B screen, with a separately pinned
[configuration](../../nebula-14b.toml) and
[recounted inputs](../../workloads/qwen-14b/README.md). It retains FP16/SDPA,
natural EOS, a 1,024-token output cap and the 31,687-token merge-source ceiling.
Its two capacity jobs and three single-timing pilots require their own evidence.
They do not reuse another model's capacity proofs or authorize a full benchmark.

The user selected this fallback when 32B remained blocked on host RAM.
`results/quality-review/nebula-followup-active.json` identifies the current
follow-up. The 32B preparation and cached shards remain preserved under an
intentional pause; do not resume that coordinator automatically alongside 14B.

The user separately authorized the matched full 14B cohort on November 16.
[input-shape-14b.toml](input-shape-14b.toml) retains the eleven settings,
three repetitions and 500-report selection. Its
[automatic continuation](../../../docs/guides/nebula-14b-benchmark.md) waits for
the three-pilot screen, completes all required admission checks, and starts
the 33 benchmark runs only after validation. The continuation has its own
source and state; the frozen three-pilot screen still ends at its original
boundary. Its original `benchmark_launch=false` is not changed.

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

## Local 1.5B/7B analysis preparation

The [model-comparison protocol](model-comparison.json) binds the two frozen
1,024-token cohorts. The [local comparison procedure](../../../docs/guides/compare-nebula-models.md)
checks matched source/reference hashes and execution controls, then exports
own-model paired speedups, timing phases, generated work, batching, memory and
the original quality decisions. It can prepare the completed 1.5B side while
7B is running. It rejects partial 7B analyses and writes only to a new local
results directory, without contacting either server or changing publication
assets.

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

## Completed matched model results

Both 1,024-token model cohorts have 33 accepted timings, complete audits and
45 structurally valid output comparisons. Their preservation verdicts remain
inconclusive. The [retained comparison](../../../evidence/nebula-model-comparison/README.md)
and [findings](../../../docs/findings.md#matched-15b-and-7b-model-cohorts)
compare runtime, batching, generated work, memory, final stopping and ROUGE.
The [local comparison guide](../../../docs/guides/compare-nebula-models.md)
provides the completed-copy command. The 7B cohort adds single-GPU model
coverage and does not extend the multi-GPU placement results.
