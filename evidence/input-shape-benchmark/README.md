# Short-wide versus long-scalar input benchmark

Campaign `a29b08707fe3b39580df` contains nine accepted runs: three repetitions
each of 2,000-token chunks at widths one and sixteen, and 32,000-token chunks at
width one. Every run uses the same 48-report high workload, 488,256 source
tokens, policy B, three GPUs, twelve partitions, FP16, a two-report FIFO window
and a 256-token output allowance per request. This separate cohort brings the
seven benchmark cohorts to 165 accepted runs. Calibration and capacity checks
remain outside that total; historical registers retain their earlier scopes.

[Analysis](analysis.json) and the [run table](runs.csv) retain every repetition,
paired effects, actual batch filling and generated work. Within-repetition job
speedup is baseline time divided by candidate time: 2,000×1 to 2,000×16 gives
1.734–1.772, and 2,000×1 to 32,000×1 gives 2.388–2.430. Dividing wide-batch
time by long-scalar time gives 1.357–1.391. The long shape changes the processing
graph from 267 chunk and 45 merge calls to 50 and two, and generated tokens fall
from 63,429 for wide batching to 12,019. These are pipeline configuration
tradeoffs with changed work and output text.

Width sixteen produces 32 physical chunk batches per run: five full and 27
partial, with mean width 8.34375. Memory rankings vary by metric and repetition;
the wide third run's reserved peak exceeds the long condition's reserved peak.
Reserved memory includes allocator cache, and one-second device samples can miss
instantaneous peaks. No timing is excluded or identified as a mandatory rerun by
the retained diagnostics.

All [nine required output pairs](required-pairs.json) pass structural validation,
but changed text leaves relative preservation inconclusive. Widening changes
19 of 48 final summaries; the long shape changes 45 relative to either short
shape. Outputs are identical across timing repetitions within each condition,
so those repetitions are not independent quality samples. ROUGE measures
reference overlap, not factual accuracy or equivalence.

[Original frozen inputs and run receipts](original/) preserve the plan,
configurations, assignments, manifests and accepted/metrics/timing records.
The [manifest](manifest.json) binds their unchanged bytes and the derived files.
[Analysis provenance](analysis-provenance.json) retains raw-member hashes and the
offline quality-report hash. The [independent receipt](independent-analysis.json)
records a separate check of timings, raw batch events, memory, output identity
and structural coverage.

The complete raw archive remains in ignored local storage at
`results/experiments/input-shape-2000x16-study-20261102/bundles/benchmark-evaluation-complete.tar.gz`.
It is 12,472,002 bytes, SHA256
`443a3dc0a925c25962d34c575d23cbb8fb781697c8537920e51aead6cc5289da`.
It retains frozen source, traces, summaries and references for raw revalidation
and offline rescoring. The compact records support publication regeneration;
they do not contain the complete text and trace inputs needed to repeat those
raw checks.

Follow the [shared offline reproduction guide](../../docs/guides/input-volume.md#retained-calibration-and-offline-review)
for a new local extraction, frozen export, quality validation and benchmark
review. The [publication guide](../../docs/report/how-to.md#evidence-and-reproduction)
explains regeneration from compact evidence without inference or server access.
