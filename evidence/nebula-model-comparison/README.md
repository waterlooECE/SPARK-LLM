# Matched 1.5B and 7B input-shape results

Both completed cohorts use the same ordered 500 GovReport source/reference
pairs, eleven shapes and three timings on physical GPU
`GPU-7594cd02-558e-7301-e9fb-f2e0caee42ef`. The local comparison checks every
frozen input and configuration, accepted attempt, saved analysis provenance,
timing and GPU identity. Only model name and pinned revision differ between
the resolved configuration fields. Architecture and generation lengths also
differ; separately timed cohorts do not isolate parameter count.

The [manifest](manifest.json) binds the original checked [comparison](comparison.json),
[66 timings](runs.csv), [condition summaries](conditions.csv),
[descriptive cross-model median ratios](cross-model-ratios.csv),
[driver phases](driver-phases.csv) and [90 output comparisons](quality-comparisons.csv).
Campaigns are `16a2a67dfd6595ad7b6f` for 1.5B and
`cb10535052329e0c6f11` for 7B. Both have 33 successful first attempts and
45 structurally valid output comparisons; preservation remains inconclusive.
The original source hashes are retained in the comparison. Source snapshots
and verified download/cleanup receipts remain under the local results index.

The two stopping screens verify identical text across all three timings before
selecting one repetition per condition. Their document rows retain 5,500
condition/report pairs per model, reusing the same 500 reports. Cap hits and
lexical flags are not factual-error or confirmed unfinished-output rates.

| Setting | 1.5B median seconds | 7B median seconds | 7B / 1.5B median |
|---|---:|---:|---:|
| 2,048 × 1 | 7,190.15 | 14,401.54 | 2.003 |
| 2,048 × 15 | 4,943.76 | 8,206.18 | 1.660 |
| 30,720 × 1 | 2,178.91 | 4,576.06 | 2.100 |

Each speedup uses its own model's same-repetition 2,048 × 1 baseline. Width
fifteen gives 1.450–1.465× for 1.5B and 1.754–1.756× for 7B. Long scalar
input gives 3.290–3.325× and 3.146–3.152× while reducing generated tokens by
79.1% and 80.6%, so that comparison changes executed work.

The 7B checkpoint has longer job time and higher reserved GPU memory at all
matched shapes, but fewer final cap hits. It has lower mean ROUGE-L in all
eleven conditions. Those differences do not establish a factual-quality
ranking. The existing automated 24-report source-consistency pilot only covers
1.5B and cannot rank the models. No new inference or source review is added.

Publication adapter `publication/model_comparison.py` checks complete coverage,
own-model baselines, descriptive median ratios, structural comparison counts
and stopping counts against retained document rows. Its three figures, native
M01–M06 charts and M07 table share checked numerical definitions. The
[analysis guide](../../docs/guides/compare-nebula-models.md) reproduces the local
comparison; [findings](../../docs/findings.md#matched-15b-and-7b-model-cohorts)
state the conclusions and limits. The comparison adds 33 new accepted 7B
observations to the publication inventory, not 66: the 1.5B cohort was already
included. The full inventory is 318 accepted timings across eleven cohorts.
