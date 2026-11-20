# Nebula trace analysis: source length and batching

This local analysis uses all 66 accepted 1.5B/7B input-shape runs on the same
500 reports. It adds no experiment or inference. The original
[model comparison](../nebula-model-comparison/README.md) retains complete-job
speedups, controls and output-preservation decisions. Both quality verdicts
remain inconclusive.

The analyzer verified 974 used input files, including 198 raw traces. Logical
events, dependencies, batch membership and worker clocks were checked, and
reconstructed token/call totals and unique generation timers match accepted
metrics. The local operation preserves 33,000 report timings; this directory
retains 11,000 report/condition medians, source-length summaries, batch records
and two figure sets. Those observations reuse 500 reports and are not
independent source samples. See the [procedure and definitions](../../docs/guides/analyze-nebula-traces.md).

## Source length and report latency

Source-only rank groups contain 166, 167 and 167 reports. At 2,048×15, the
median paired report-latency ratios relative to each model's own 2,048×1
condition are:

| Source-length group | 1.5B | 7B | Median chunk-width exposure, both models |
|---|---:|---:|---:|
| Shortest third | 1.444× | 1.719× | 7.00 |
| Middle third | 1.486× | 1.800× | 9.00 |
| Longest third | 1.575× | 1.914× | 12.67 |

Ratios pair each report within a model and timing repetition before collapsing
the three timings. Longer reports have more chunk calls and encounter wider
batches in these traces. This is an association under the fixed FIFO and
two-report admission policy, not an isolated effect of source length.
Report latency excludes initialization and overlaps other in-flight reports;
these ratios are distinct from complete-job speedups.

![Report latency and generated work across source length](figures/trace-source-length.png)

The graph uses ten source-only bins of 50 reports. Points are medians and
shading shows report quartiles after collapsing timings, not uncertainty
intervals. Final-call lengths and cap-hit fractions by source group are retained
in [length-strata.csv](length-strata.csv); these stopping flags do not establish
factual accuracy or complete endings.

## Batch fill and scalar work

| Requested chunk width | Observed mean, both models | Full chunk batches | 1.5B scalar merge share | 7B scalar merge share |
|---|---:|---:|---:|---:|
| 1 | 1.00 | 100.0% | 25.6% | 25.7% |
| 8 | 6.18 | 53.6% | 37.0% | 44.0% |
| 12 | 8.34 | 29.7% | 37.5% | 45.2% |
| 15 | 9.36 | 20.1% | 37.8% | 45.5% |

Shares use unique `model.generate` timers, counting each tensor batch once.
Chunk generation decreases with wider batches while scalar merges remain
roughly constant. Combined with limited batch fill, this is consistent with
the small observed width-twelve-to-fifteen job-time change. It does not prove
which mechanism causes that plateau. The retained
[batch runs](batch-runs.csv) and [width histograms](batch-widths.csv) contain
all conditions and timing repetitions.

![Observed batch fill and separate generation timers](figures/trace-batching.png)

At width fifteen, EOS-inactive chunk generation slots are 55.1% for 1.5B and
37.5% for 7B. They are logical slot counters, not percentages of physical GPU
idle time. Input-padding slots are 8.87% for both models. The fixed source
workload and request grouping match; generated lengths and stopping differ.

## Long-input interpretation

Changing 2,048×1 to 30,720×1 reduces chunk/merge calls from 2,837/496 to 515/14
for each model. Reports requiring a merge fall from 494/500 to 14/500.
Generated tokens fall by 79.1% for 1.5B and 80.6% for 7B. Scalar merges then
account for about 1.9–2.0% of generation timers. These jobs execute a different
summarization graph and produce different outputs, so their shorter runtime
does not establish equal-output throughput or equivalent quality.

All CSV values and figures are derived from the retained
[analysis](analysis.json). The [manifest](manifest.json) binds the retained
artifacts; [plot provenance](plot-provenance.json) binds rendering inputs and
outputs. Raw extraction and the exploratory design are preserved under
`results/operations/nebula-trace-analysis-20261117T113000Z/`. The
[reproduction procedure](../../docs/guides/analyze-nebula-traces.md#reproduce-the-analysis)
reads only local copies and writes to a new directory.
