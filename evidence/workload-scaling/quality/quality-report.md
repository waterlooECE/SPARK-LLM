# Offline summary validation

Campaign: `146fc453b9c1518ee06b` (benchmark).
Assessed 30 of 30 planned runs. Campaign complete: true.

Only revalidated successful, nonexcluded attempts are scored. Other run states are retained in the JSON report.

ROUGE uses Porter stemming and document-macro means. Differences are candidate minus baseline; ranges describe document differences, not confidence intervals. Identical text establishes relative output preservation. ROUGE differences do not establish factual accuracy or a quality pass threshold.

| Baseline | Candidate | Changed documents | ROUGE-1 F1 difference | ROUGE-2 | ROUGE-L |
|---|---|---:|---:|---:|---:|
| r001-n16-a-p3-b1 | r001-n16-b-p3-b1 | 0/16 | +0.000000 | +0.000000 | +0.000000 |
| r002-n16-a-p3-b1 | r002-n16-b-p3-b1 | 0/16 | +0.000000 | +0.000000 | +0.000000 |
| r003-n16-a-p3-b1 | r003-n16-b-p3-b1 | 0/16 | +0.000000 | +0.000000 | +0.000000 |
| r001-n32-a-p3-b1 | r001-n32-b-p3-b1 | 0/32 | +0.000000 | +0.000000 | +0.000000 |
| r002-n32-a-p3-b1 | r002-n32-b-p3-b1 | 0/32 | +0.000000 | +0.000000 | +0.000000 |
| r003-n32-a-p3-b1 | r003-n32-b-p3-b1 | 0/32 | +0.000000 | +0.000000 | +0.000000 |
| r001-n48-a-p3-b1 | r001-n48-b-p3-b1 | 0/48 | +0.000000 | +0.000000 | +0.000000 |
| r002-n48-a-p3-b1 | r002-n48-b-p3-b1 | 0/48 | +0.000000 | +0.000000 | +0.000000 |
| r003-n48-a-p3-b1 | r003-n48-b-p3-b1 | 0/48 | +0.000000 | +0.000000 | +0.000000 |
| r001-n32-a-p2-b1 | r001-n32-b-p2-b1 | 0/32 | +0.000000 | +0.000000 | +0.000000 |
| r002-n32-a-p2-b1 | r002-n32-b-p2-b1 | 0/32 | +0.000000 | +0.000000 | +0.000000 |
| r003-n32-a-p2-b1 | r003-n32-b-p2-b1 | 0/32 | +0.000000 | +0.000000 | +0.000000 |
| r001-n16-a-p1-b1 | r001-n16-b-p1-b1 | 0/16 | +0.000000 | +0.000000 | +0.000000 |
| r002-n16-a-p1-b1 | r002-n16-b-p1-b1 | 0/16 | +0.000000 | +0.000000 | +0.000000 |
| r003-n16-a-p1-b1 | r003-n16-b-p1-b1 | 0/16 | +0.000000 | +0.000000 | +0.000000 |

## Required output-preservation check

Check `workload-scaling`: **pass**.
Assessed 15 of 15 required comparisons.
Relative output preservation for the named pairs only; not factual accuracy or campaign completion.

| Baseline | Candidate | Structure | Relative output | Decision | Reason |
|---|---|---|---|---|---|
| r001-n16-a-p3-b1 | r001-n16-b-p3-b1 | pass | pass | pass | Every matched document has identical summary text |
| r001-n32-a-p3-b1 | r001-n32-b-p3-b1 | pass | pass | pass | Every matched document has identical summary text |
| r001-n48-a-p3-b1 | r001-n48-b-p3-b1 | pass | pass | pass | Every matched document has identical summary text |
| r001-n16-a-p1-b1 | r001-n16-b-p1-b1 | pass | pass | pass | Every matched document has identical summary text |
| r001-n32-a-p2-b1 | r001-n32-b-p2-b1 | pass | pass | pass | Every matched document has identical summary text |
| r002-n16-a-p3-b1 | r002-n16-b-p3-b1 | pass | pass | pass | Every matched document has identical summary text |
| r002-n32-a-p3-b1 | r002-n32-b-p3-b1 | pass | pass | pass | Every matched document has identical summary text |
| r002-n48-a-p3-b1 | r002-n48-b-p3-b1 | pass | pass | pass | Every matched document has identical summary text |
| r002-n16-a-p1-b1 | r002-n16-b-p1-b1 | pass | pass | pass | Every matched document has identical summary text |
| r002-n32-a-p2-b1 | r002-n32-b-p2-b1 | pass | pass | pass | Every matched document has identical summary text |
| r003-n16-a-p3-b1 | r003-n16-b-p3-b1 | pass | pass | pass | Every matched document has identical summary text |
| r003-n32-a-p3-b1 | r003-n32-b-p3-b1 | pass | pass | pass | Every matched document has identical summary text |
| r003-n48-a-p3-b1 | r003-n48-b-p3-b1 | pass | pass | pass | Every matched document has identical summary text |
| r003-n16-a-p1-b1 | r003-n16-b-p1-b1 | pass | pass | pass | Every matched document has identical summary text |
| r003-n32-a-p2-b1 | r003-n32-b-p2-b1 | pass | pass | pass | Every matched document has identical summary text |
