# Chunk size and batching

For the comparison of one longer input with several fixed 2,048-token inputs,
use the separate [input-volume study](input-volume.md). This guide describes
the rectangular size-by-width design retained by the earlier campaign.

This optional supporting experiment compares source chunk size and fixed tensor
batching on the same unchanged documents. Larger chunks change the number of
chunk and merge calls and may change summary quality. They also increase the
input length of each tensor row. The existing inference path uses a growing
[KV cache](https://huggingface.co/docs/transformers/v4.51.3/kv_cache), so capacity
must be checked for each size and batch width together. The largest feasible
size is a capacity observation; throughput at that size requires a separate
measurement.

The retained [three-GPU capacity screen](../../evidence/chunk-size-capacity/README.md)
contains verified uniform width-one/two proofs for all five candidate sizes,
with exact allocated/reserved peaks and frozen source. Those historical checks
did not test long padded batches. The 16,384-token, width-two measured condition
subsequently ran out of GPU memory on a padded batch despite passing calibration.
Uniform synthetic capacity and a calibration subset do not establish capacity
for every batch shape in the evaluation workload.
The separate [padding-aware screen](../../evidence/chunk-size-padding-capacity/README.md)
passes on all three GPUs through 12,288 tokens and reproduces the 16,384-token,
width-two OOM. These are capacity observations, separate from benchmark timings.

## Select feasible settings

The candidate sizes are 2,048, 4,096, 8,192, 12,288 and 16,384 source tokens at
widths one and two. The 2,048-token size matches the baseline. Check capacity in
increasing size order, extending to 12,288 and 16,384 only when the smaller
checks leave memory headroom. The candidate list does not establish GPU limits.

Larger chunks increase input length per call without changing the source
documents or their total source-token count. Source tokens and the chat wrapper,
together with the fixed output allowance, must fit the context limit. A condition
that exceeds it cannot be made to fit by truncating documents or reducing the
output cap.

On the configured driver, run a separate capacity check for each size, using a
new shared output directory every time. For example:

```bash
.venv/bin/python scripts/submit_cluster.py \
  --config configs/local.toml scripts/check_batch_capacity.py \
  --config configs/local.toml --chunk-source-tokens 4096 --widths 1 2 \
  --output /absolute/shared/path/to/capacity-s4096
```

The override is saved in `resolved-config.json`. The diagnostic forces full
chunks, left-padded full/half-length batches and the full output allowance on
every allocated GPU, and checks the longest scalar merge. Retain failures and
successful memory evidence using the [calibration procedure](calibration.md).
Review device memory and allocated/
reserved peaks, then run complete calibration documents to check actual batch
occupancy, exact source coverage, accepted summaries and quality at each setting.
Synthetic success alone is insufficient for a measured condition.

Use `--widths 1` for a separate scalar-only proof. This lets a larger size be
checked without requiring width two to fit. A failed diagnostic records its
requested widths and source limit; it does not establish success for an earlier
width in that invocation. Keep any successful scalar-only proof separately.

Choose a common higher width that fits every retained size. A size that fits at
width one may fail at width two. Record that limitation; use a smaller size for
the controlled grid and remove infeasible size pairs before freezing. If testing
the largest scalar-only size is useful, declare it as a separate condition outside
this comparison. Width four requires its own
capacity checks. There is no automatic search, fallback, retry or cap reduction.
Capacity on two workers does not validate a later three-worker campaign.

## Freeze and run

Use [the example specification](../../configs/experiments/chunk-size-batching.example.toml).
It selects token-balanced placement on one high-variability manifest and inherits
GPU count, partition count, document admission and other controls from its base
configuration. Keep the optional study small; additional placement policies or
workloads require separate groups only when needed.

Each condition sets `chunk_source_tokens` and `chunk_width`. A
`chunk_size_batching` comparison requires at least two sizes, each at width one
and the same higher width. The freezer rejects differences in source manifest,
partition membership, placement policy, scheduling or other inference controls.
Merges remain scalar with the same payload/output limits and source-derived
planning rule. Each size has its own graph; widths at a fixed size must use the
same graph. Policy C's existing scalar calibration cannot be reused for this grid.

After selecting settings from disjoint calibration, freeze the benchmark:

```bash
.venv/bin/python scripts/run_experiments.py freeze \
  --spec configs/experiments/chunk-size-batching.example.toml \
  --output /absolute/shared/path/to/chunk-size-campaign
.venv/bin/python scripts/run_experiments.py commands /absolute/shared/path/to/chunk-size-campaign
.venv/bin/python scripts/run_experiments.py run /absolute/shared/path/to/chunk-size-campaign
.venv/bin/python scripts/run_experiments.py report /absolute/shared/path/to/chunk-size-campaign
```

Set paths and the local base configuration before freezing. For a small
one/two-GPU check use `purpose="development_correctness"`, `repetitions=1` and a
small disjoint evaluation manifest. A calibration campaign instead uses
`purpose="calibration"` and calibration documents. Neither supplies the promised
three-GPU study. Keep measured execution after the primary study, as the proposal
specifies. The runner saves a seeded run order and retains every attempt. An
error stops submission for review; settings in a frozen campaign never change.

## Read the comparison

`reports/summary.json` includes `chunk_size_batching`:

- `batching_by_chunk_size` compares width one with the higher width at each size.
- `chunk_size_effects` compares each larger size with the smallest declared size
  at each fixed width. This reference is explicit and is not a previous run.

Each pair reports job times, seconds saved and speedup. Work measurements include
chunk/merge call counts, generated work and stage-level work totals, with padding/EOS waste
and actual batch occupancy. Per-worker memory peaks are saved alongside ROUGE-L
and output equality.

Complete-job time includes preparation, placement and startup. A chunk-size
change can alter the graph and generated workload, so its effect applies to the
whole summarization pipeline. Per-document ROUGE-L and generated work are part
of assessing any throughput/quality tradeoff. These measurements do not establish
factual accuracy or coherence.

Only successful matched repetitions contribute. Missing, failed, excluded or
invalid cells have explicit states and no substituted time. Feasible smaller
pairs remain reportable when a larger cell is unavailable; the group stays
incomplete. These offline checks need no GPU:

```bash
.venv/bin/python -m unittest tests.unit.test_chunk_sizes -v
```
