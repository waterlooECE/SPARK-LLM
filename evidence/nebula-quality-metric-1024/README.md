# Automated 1,024-token quality pilot

This publication subset retains only automated LongDocFACTScore/BARTScore
measurements from campaign `16a2a67dfd6595ad7b6f`. A fixed-seed sample of 24 of
the 500 evaluation reports supplies R1 baseline, width-fifteen and longest-scalar
outputs at the 1,024-token cap. The 72 report/setting pairs contain 63 unique
source/summary combinations, all scored successfully. Identical outputs across
the three timing repetitions do not add independent quality samples.

The original automated `report.json`, `scores.csv` and `backend.json` retain
sample membership, source/reference/summary hashes, scores, truncation and model
revisions. The [manifest](manifest.json) binds these bytes to the original local
prepared inputs and full scoring records.

| Source tokens × width | Mean score | Mean paired change | Evaluator truncation |
|---|---:|---:|---:|
| 2,048 × 1 | -4.57231 | 0.00000 | 9/24 |
| 2,048 × 15 | -4.59283 | -0.02052 | 9/24 |
| 30,720 × 1 | -4.57071 | +0.00160 | 9/24 |

Paired changes subtract the same report's short-scalar baseline. Higher,
less-negative scores indicate model-estimated source consistency. They are not
factual-error percentages. This descriptive pilot has no calibrated GovReport
quality threshold and does not establish equivalence or rank factual accuracy.
It evaluates only 1,024-token outputs, so it supplies no factual-quality
comparison with 256 tokens.

At least one source sentence is truncated during embedding in 24 of the 63
unique evaluations. No summary embedding, BART source candidate or BART target
is truncated. All observations remain included. The embedding token limit is
128; the BART token limit is 1,024. These evaluator limits are separate from the
summarizer's output cap.

The [publication adapter](../../src/spark_llm_summarization/publication/nebula_quality.py)
checks complete membership and recomputes condition means, paired changes and
truncation from the retained scores. Shared report/deck data are in
[nebula_1024_data.json](../../docs/report/data/nebula_1024_data.json); the paper
table and native slide table Q09 use the same checked values. Finding E25 in the
[evidence map](../../docs/report/evidence-map.md#automated-nebula-quality-pilot-e25)
records the interpretation limits. The original benchmark verdict stays
inconclusive. No experiment, download or rescoring is required to rebuild these
publication assets.
