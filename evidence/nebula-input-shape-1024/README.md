# 1,024-token single-GPU input-shape results

Campaign `16a2a67dfd6595ad7b6f` contains 33 successful first attempts: eleven
conditions and three timings on the same 500 natural reports, totaling
5,276,717 source tokens. Qwen2.5-1.5B-Instruct uses FP16/SDPA on the same
RTX PRO 6000 Blackwell Max-Q GPU as the earlier cohort. Placement B, K=12,
two reports in flight and scalar merges remain fixed. Generation is greedy,
with natural EOS, a 1,024-token cap and a 31,687-token merge-source ceiling.

This is a separate cohort from [the 256-token study](../nebula-input-shape/README.md).
Its own 2,048×1 baseline supplies every paired speedup. All 45 declared output
comparisons pass structural checks and change text; relative preservation
remains inconclusive. ROUGE measures reference overlap, and factual consistency
is not established for these outputs. Repetition text, scores and generated
work are identical within each condition, so timing repeats are not independent
quality samples.

- `analysis.json` retains all 33 timings, work and worker measurements, and
  all 45 declared quality contrasts without repeating per-document arrays.
- `receipts.json` retains original timing/configuration/worker-identity records
  and measured work aggregates. No raw traces are required for publication builds.
- `plan.json` and `requirements.json` preserve frozen controls and pairs byte for byte.
- `manifest.json` binds the compact files, original analysis outputs and original
  receipt hashes to the complete archive, SHA-256
  `0b5dfef4c7aca03b59ea0a00a3f5637029dc4520908bcab2845e524ddd424d8a`.
- `quality-review/` retains a final-call stopping screen of 5,500 condition/document
  pairs. The same 500 source reports appear in eleven conditions. Counts use R1
  once per condition after verifying identical summaries in all three repetitions.
  Cap hits and lexical ending flags do not establish unfinished text or factual errors.

Full archived results remain under
`results/experiments/nebula-input-shape-20261108T202128086231Z/` on the experiment
owner's computer. Snapshot `20261111T113943Z` keeps separate driver and checkpoint
views, with analysis under `checkpoints/analysis/`. These copies are not extra runs.

Regenerate the selected figures and editable slide data with
`make publication-assets`; use `make presentation`, `make report` and
`make check-publication` through the repository guides. The optional
`scripts/retain_nebula_results.py --output-budget 1024` command selects compact
inputs from a completed local snapshot into a new directory. The separate
`scripts/screen_summary_endings.py` command produces the saved final-call CSV
and screen; `quality-review/manifest.json` binds their selected bytes. The original
campaign and earlier evidence remain unchanged.

See [findings](../../docs/findings.md#nebula-1024-token-input-shape-follow-up)
and [the evidence map](../../docs/report/evidence-map.md#nebula-1024-token-follow-up-e24).
