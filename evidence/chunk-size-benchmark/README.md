# Chunk-size and width-two batching evidence

Campaign `e5d3e6fdb0cab112e29d` has 27 accepted runs across nine conditions.
The frozen plan contains 30 runs. The first 16,384-token width-two attempt failed
with OOM; its other two repetitions remain pending and explicitly deferred.
No failed timing is substituted, and all 39 declared quality pairs remain required.

`analysis.json` and `runs.csv` retain full-precision observations, paired effects
and the variation review. The compact record is about 1.2 MB. `original/` contains
unchanged frozen inputs and accepted timing/configuration receipts, verified by
`manifest.json`. These files support publication regeneration without model files,
datasets or raw traces. The main study's 84-run and original combined 129-run
registers retain their historical scopes; this is a separate 27-run cohort.

The complete raw checkpoint remains outside Git at
`results/experiments/chunk-size-benchmark-20261102/bundles/chunk-size-evaluation-checkpoint-cc59055543aca06c.tar.gz`.
It is 35,189,140 bytes, SHA256
`f262f8cae8c5f83c0aa00db65dee5bef73fef1bc95bb98af1c115d587698df75`.
It preserves traces, summaries, source, the failed attempt and pending states.
`analysis-provenance.json` binds the offline review to raw member hashes and the
quality-report hash. `manifest.json` also records the original offline export
and quality-output checksums; their larger files remain in the local analysis.
The deferral review and the separate
[padded capacity screen](../chunk-size-padding-capacity/README.md) explain the
unavailable cell. Retaining the compact record does not replace raw-trace validation.

## Findings

- Width-two speedup spans 1.247–1.276 at 2,048 tokens and 1.071–1.108 at 4,096.
  It falls below one at 8,192 (0.927–0.949) and 12,288 (0.783–0.804).
- Scalar median time falls from 391.44 to 177.84 seconds, while chunk/merge calls
  fall from 262/45 to 58/8. Chunk size changes generated work and final text.
- All 33 available pairs pass structural checks. All change text and remain
  inconclusive for relative preservation. Six pairs are unavailable, so the
  overall requirement set remains failed rather than passed.
- The third 2,048-token runs have longer completion tails. All accepted runs
  retain zero failed/retried Spark tasks and GPU sampling errors. No accepted
  timing is excluded or designated a mandatory rerun from these diagnostics.

## Reproduce the analysis

Publication-only reproduction uses `make publication-assets`, then `make report`
and `make presentation` with the authoring runtime configured. It needs no raw
archive. The [paper guide](../../docs/report/how-to.md) covers those commands.

For independent raw validation, extract the checkpoint using the bundle tools
in the [evidence guide](../README.md) to
`results/analysis/chunk-size-benchmark-20261102/evidence/chunk-size`.
Set `PYTHONPATH` to that campaign's `source/src` and run its saved
`source/scripts/export_results.py` and `source/scripts/validate_summaries.py`,
using `required-pairs.json` here. Write to new sibling directories named
`chunk-size-export` and `chunk-size-quality`, respectively. The quality command
returns a nonzero acceptance status because six partners are missing; retain
that result. Then use the current review command:

```bash
PYTHONPATH=src .venv/bin/python scripts/analyze_chunk_sizes.py \
  --analysis-root results/analysis/chunk-size-benchmark-20261102 \
  --deferrals results/experiments/chunk-size-benchmark-20261102/control/deferral-review-20261102/review.json \
  --output results/analysis/chunk-size-benchmark-20261102/review-check
```

The deferral path needs its original evidence companions, whose hashes the
review checks. Full raw analysis requires those retained local artifacts;
the compact publication record alone cannot rescore summary text.
