# Output-budget calibration

Eighteen single-timing pilots compare output caps of 256, 512 and 1,024 for
both pinned Qwen models. Each uses the same 24 reports, disjoint from the
500-report evaluation set, and one physical Nebula GPU. Input shapes are
2,048×1, 2,048×15 and 30,720×1. Original experiment records remain unchanged.

- `comparison.json` retains all measurements, document-level ROUGE and text
  hashes, with the original input and archive checksums.
- `cases.json` retains selected ending checks and a source-checked factual
  contradiction. Offsets refer to canonical source text or saved summaries.
- `manifest.json` binds the selected comparison and cases to their checksums.
  `summary.json` preserves the earlier 256/512 screening summary.

The selected common benchmark cap is **1,024 tokens**, with natural EOS and a
31,687-token merge-source ceiling. This reduces clipping within the tested
capacity. ROUGE-L declines against 512 in five of six configurations, and
repetition and factual errors remain. These findings do not establish overall
quality rankings or defect rates. The 1,024-token cap also changes merge fan-in
and measured work. Single pilot timings cannot establish repeated speedups.

The comparison combines the completed screens
`nebula-output-budget-20261107T221722551857Z` and
`nebula-output-budget-1024-20261108T144044172172Z`. Each configuration runs once;
the recurring reports do not supply independent workload samples. The original
500-report, 256-token benchmark remains a separate cohort.

`scripts/check_output_budget.py compare` regenerates the comparison from
completed collected screens. `--studies` selects those directories and
`--output` must name a new directory. It verifies the original bundles,
source/reference identities and output hashes before comparing controls.
Use `--help` for its arguments. Publication builds use these compact records
without requiring raw archives; see the [evidence map](../../docs/report/evidence-map.md#nebula-output-budget-e23).
