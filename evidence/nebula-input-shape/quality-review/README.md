# Saved-summary checks

This local analysis uses the completed 1.5B Nebula campaign
`2d503ecb2eccc4fdb76b`. Original sources, outputs and benchmark records remain
unchanged. It adds no inference runs and does not replace the saved acceptance
decision or ROUGE scores.

## Ending screen

All 33 accepted output sets were checked against saved source/reference and
summary hashes. Each condition reproduces the same text across its three
timings, so the screen counts R1 once per condition: 500 reports in each of
eleven conditions, or 5,500 condition-document pairs. These are the same 500
reports throughout, not 5,500 independent documents.

`screen.json` records the counts, original input hashes and implementation hash.
`endings.csv` retains document IDs, summary hashes, final graph nodes and flags.
The final inference is identified through each document's saved graph; capped
intermediate calls are excluded from final-output counts.

| Source limit × width | Final call reaches cap | Cap and no terminal punctuation |
|---|---:|---:|
| 2,048 × 1 | 427/500 | 407/500 |
| 2,048 × 2 | 431/500 | 405/500 |
| 2,048 × 4 | 427/500 | 403/500 |
| 2,048 × 8 | 428/500 | 406/500 |
| 2,048 × 12 | 427/500 | 399/500 |
| 2,048 × 15 | 429/500 | 404/500 |
| 4,096 × 1 | 370/500 | 345/500 |
| 8,192 × 1 | 395/500 | 365/500 |
| 16,384 × 1 | 389/500 | 369/500 |
| 24,576 × 1 | 382/500 | 358/500 |
| 30,720 × 1 | 378/500 | 354/500 |

A cap hit is a recorded stopping outcome. Missing terminal punctuation and
connector endings are lexical flags requiring inspection. Markdown closing
marks are ignored when checking punctuation. A complete list item can lack
punctuation, and a capped output can finish a sentence. Neither flag is an
unfinished-output rate or a factuality score.

To recompute the screen from the completed local snapshot:

```bash
.venv/bin/python scripts/screen_summary_endings.py \
  --campaign results/experiments/nebula-input-shape-20261106T133859625738Z/evidence/input-shape \
  --output results/nebula-ending-check
```

The output directory must be new. Other completed local campaigns can be
selected with `--campaign`; the directory must contain `plan.json` and its
accepted attempts. Differing text across repetitions stops deduplication rather
than silently omitting outputs.

## Verified examples

`cases.json` retains exact summary text, source excerpts with character offsets,
source/reference/summary hashes and final-call stopping evidence. All quoted
passages were matched to the saved records. Each named summary hash also
matches its three accepted timing repetitions.

| Case | Finding | Scope |
|---|---|---|
| NQ01 | `GAO_GAO-16-239`, width 15: changes a reduction of 40 aides to 40 percent and says the requirement was not addressed, contrary to the source. | Factual contradiction in a named changed output; baseline is not certified error-free. |
| NQ02 | `CRS_RL33551`, width 15: says H.R. 5576 passed Congress and was signed. The source says action was not completed; H.J.Res. 20 supplied the enacted funding. | Factual contradiction. |
| NQ03 | Same report, width one: output covers only additional Cuba resources and omits the central appropriations developments. Its final merge reaches EOS after 58 generated tokens. | Central-content omission despite a completed ending. |
| NQ04 | `GAO_GAO-14-699`, widths one/fifteen: stops after `if the project is`. | Confirmed unfinished clause at the output cap. |
| NQ05 | `CRS_R45182`, scalar S=30,720: stops inside `**Elig`. | Confirmed unfinished heading at the output cap. |
| NQ06 | `CRS_RL34491`: the checked 60-vote/cloture statement is source-supported and identical in the three inspected shapes. | A supported claim, not whole-study factual certification. |
| NQ07 | `GAO_GAO-14-699`, scalar S=30,720: ends with `The Corps does not have a comprehensive policy`. | Flagged, but the last clause can stand alone; not classified as confirmed unfinished. |
| NQ08 | `CRS_R42455`, width 15: output concentrates on superconducting magnetic energy storage (SMES) and omits the broader grid/transportation scope. The final merge reaches EOS after 190 tokens. | Central-content omission; no error-rate estimate. |

These targeted checks follow observed overlap changes and selected source-length
examples. They are exploratory counterexamples, not a random sample, a complete
claim audit or a measured factual-error prevalence. The ending command
reproduces the screen; it does not generate or automatically validate these
semantic judgments. No noninferiority margin is chosen after observing results.
