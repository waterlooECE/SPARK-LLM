# Batching interaction and partition-count reports

These offline reports use accepted campaign results. Declare comparisons before
freezing the campaign; do not edit a frozen plan after observing results. Existing
condition IDs can appear in multiple comparison groups without submitting the
same scientific condition again.

## Batching interaction

Use one input manifest, fixed GPU/partition counts and the same inference,
startup, queue and admission settings. Select A/B at chunk width one and at one
higher calibrated width. Keep merge width one and document-owned execution.
Low- and high-variability workloads use separate groups.

Add this declaration to the campaign specification after defining its conditions:

```toml
[[comparisons]]
id = "high-batching"
kind = "batching_interaction"
conditions = ["high-equal-b1", "high-balanced-b1", "high-equal-bhigh", "high-balanced-bhigh"]
```

After running the frozen campaign, use the existing report command:

```bash
.venv/bin/python scripts/run_experiments.py report /absolute/path/to/campaign
```

`reports/summary.json` includes `batching_interactions`. For each fully matched
repetition, define the token-balancing benefit as `T(A)-T(B)`. The reported change
is:

```text
[T(A, high batch)-T(B, high batch)] - [T(A, batch 1)-T(B, batch 1)]
```

Positive change means more seconds saved by token balancing at the higher width.
This is an absolute-time contrast; it is not a significance test or a claim about
unchanged relative speedup. The report retains individual job times, generated
work, ROUGE-L, output-hash equality and max/median task ratios alongside it.

Each cell also reports the actual chunk-batch histogram, achieved maximum width,
and full/partial batch counts. The saved physical histogram includes scalar
merges; the report subtracts their known call count and checks that remaining
batch slots account for every chunk call. A requested higher width may still
produce only width-one batches. Memory/capacity validation on all required GPUs
remains a separate prerequisite for measured runs.

## Partition-count sensitivity

Use A/B at `K=p` and one larger fixed `K`, with the same manifest, GPU count,
chunk width and other controls. For example, reuse the main `K_main` cells:

```toml
[[comparisons]]
id = "high-partitions"
kind = "partition_count"
conditions = ["high-equal-kp", "high-balanced-kp", "high-equal-b1", "high-balanced-b1"]
```

`partition_count_sensitivity` reports each policy's complete-job seconds saved
by the larger `K`, plus the change in token-balancing benefit. These job times
already include placement and scheduling costs; no overhead is subtracted again.
Task ratios, generated work and quality remain visible for interpretation.

Same-K A/B summaries do not require the cross-K partners to finish. They report
the signed seconds difference and `ln(T_A / T_B)`, with the original driver
start-time gap. The [exported policy-pair table](result-exports.md) retains all
planned repetitions and marks unavailable partners explicitly. Workloads and
partition counts stay in separate groups. The four-cell K contrast still needs
all four accepted conditions in a repetition.

## Completeness and verification

A repetition contributes a contrast only when all four cells succeeded and use
the same processing graph. Missing, failed, excluded and invalid cells remain
unavailable; no zero values or substitute baselines fill the gaps. Reports list
incomplete repetitions, completed/expected counts and descriptive variation.

The freezer rejects changed manifests, altered fixed controls, duplicate cells,
missing A/B treatments and unsupported levels. Unit checks cover known contrast
values, incorrect graphs, partial repetitions, actual batching and campaign
freeze/report integration. These checks need no GPU. Scientific conclusions
still require the planned validated hardware and measured repetitions.
