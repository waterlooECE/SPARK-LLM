# Offline summary validation

Campaign: `0aa095636918156d9378` (benchmark).
Assessed 6 of 6 planned runs. Campaign complete: true.

Only revalidated successful, nonexcluded attempts are scored. Other run states are retained in the JSON report.

ROUGE uses Porter stemming and document-macro means. Differences are candidate minus baseline; ranges describe document differences, not confidence intervals. Identical text establishes relative output preservation. ROUGE differences do not establish factual accuracy or a quality pass threshold.

| Baseline | Candidate | Changed documents | ROUGE-1 F1 difference | ROUGE-2 | ROUGE-L |
|---|---|---:|---:|---:|---:|
| r001-document-owned | r001-independent-chunks | 0/1000 | +0.000000 | +0.000000 | +0.000000 |
| r002-document-owned | r002-independent-chunks | 0/1000 | +0.000000 | +0.000000 | +0.000000 |
| r003-document-owned | r003-independent-chunks | 0/1000 | +0.000000 | +0.000000 | +0.000000 |

## Required output-preservation check

Check `planned-output-comparisons`: **pass**.
Assessed 3 of 3 required comparisons.
Relative output preservation for the named pairs only; not factual accuracy or campaign completion.

| Baseline | Candidate | Structure | Relative output | Decision | Reason |
|---|---|---|---|---|---|
| r001-document-owned | r001-independent-chunks | pass | pass | pass | Every matched document has identical summary text |
| r002-document-owned | r002-independent-chunks | pass | pass | pass | Every matched document has identical summary text |
| r003-document-owned | r003-independent-chunks | pass | pass | pass | Every matched document has identical summary text |
