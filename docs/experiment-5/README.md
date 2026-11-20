# Experiment 5: execution policy on 1,000 reports

[experiment-5.pdf](experiment-5.pdf) explains Experiment 5 (Study 5, issue #77):
document-owned versus independent-chunk execution on the 1,000-report
high-variability workload, three repetitions each. Independent chunks finished
first in all three pairs, with a median saving of 1.16%; summaries were identical
between paired runs. Three repetitions do not establish a speedup.

| Path | Contents |
|---|---|
| `experiment-5.tex`, `experiment-5.pdf` | Write-up source and compiled PDF |
| `data/` | Analysis export tables for campaign `0aa095636918156d9378` and the summary quality report |
| `figures/` | Exported figures in PDF and PNG |

`data/execution-policy-pairs-compact.csv` is a column subset of the exported
`execution-policy-pairs.csv`, which embeds per-document assignments and is about
2 MB. Proof-of-run logs and raw-data checksums are in
[evidence/experiment-5](../../evidence/experiment-5/).

Rebuild the PDF from this folder with `latexmk -pdf experiment-5.tex`.
