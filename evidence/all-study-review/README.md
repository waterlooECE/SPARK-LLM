# Combined timing and rerun review

This review covers 120 accepted benchmark runs in four frozen campaigns:
72 principal, 12 natural, six execution-policy and 30 workload-size/weak-scaling
runs. All 40 conditions have repetitions 1–3. The earlier first-repetition
analysis is superseded for these completed comparisons; no historical snapshot
counts as extra independent evidence.

`runs.csv` joins every accepted run to the original timing, metrics and resolved
configuration members in the raw archives. `condition-review.csv` ranks all
40 within-condition runtime ranges. `attempts.csv` inventories all 121 raw
attempts and identifies which are accepted for analysis. No archive, frozen
configuration or original result was changed.

## Decision

**No mandatory reruns and no exclusions.** Every accepted run passes its
recorded structural acceptance, with no failed/retried Spark tasks or GPU
sampler errors and one model load per allocated worker. The quota-interrupted
`r003-n16-a-p1-b1/attempt-0001` remains in the archive. Its explicit accepted
retry is already included, so another retry is not pending. The
[decision record](rerun-decision.json) records that no new GPU batch was launched.

The largest relative ranges are 17.05% for size N32 A,p3,w1, 11.57% for size
N16 A,p3,w1, 10.85% for natural A,p3,w1 and 10.42% for high A,p3,w4.
This ranking describes observed variation. The ranges do not establish
skewness, significance or an outlier population. Large ranges alone do not
justify replacing a valid slow measurement.

The size N32 slow repetition has an 83.02 s native final-worker tail, versus
23.85 and 19.17 s. Size N16 A has tails of 3.10, 37.19 and 38.25 s while its
time outside execution stays at 36.63–36.79 s. These are task completion
intervals, not physical GPU-idle measurements or isolated counterfactual savings.
Independent chunk and merge tails are not added to combined document tails.

Across the accepted runs, time outside execution is 36.23–39.20 s, initialization
and warmup are 23.56–25.83 s, and assignment is below 1.57 ms. Complete-job
comparisons already include these costs. Saved pre-run checks do not establish
continuous absence of interference.

All 120 declared output comparisons across the separate campaigns pass
structural validation. Ninety-three preserve identical text and 27 changed-text
cases remain inconclusive. Every condition preserves its own text across its
three timings. Additional timing repetitions do not establish semantic quality
or factuality. The frozen quality rules remain unchanged.

If greater precision is needed, confirmation uses a separate predeclared,
randomized matched campaign, including the comparison partners and retaining
all original observations. The existing sequential controller can collect such
a campaign without individual launches. This review identifies no required
conditions to submit, so no confirmation campaign is frozen or started.

## Implementation implications

These results identify no inference or partitioning correctness defect requiring
a runtime change. Retain competitive native partition controls in future studies.
Observed batching waste and sampled memory do not establish the benefit or
capacity of another scheduler, larger batch or quantized model. Existing retry
history and per-run probe retention address the documented collection gaps;
new runtime treatments require their own validation and frozen controls.

## Reproduce locally

From the repository root after `make setup`:

```bash
.venv/bin/python evidence/all-study-review/analysis-source/analyze.py \
  --output results/all-study-review-reproduction
```

Use a new output directory. This reads the original archives directly, along
with this checkpoint's 120-run input register and retained quality decisions. Scientific
JSON/CSV outputs reproduce without server access or inference. `provenance.json`
records input and output hashes. The analyzer's own source hash is retained.

Publication assets use the checked record:

```bash
.venv/bin/python research_review/report/figure_sources/prepare_rerun_review.py
```

Follow the [selected-document build instructions](../../research_review/README.md)
for PDF and PowerPoint generation. The [findings](../../docs/findings.md#combined-review-and-rerun-decision)
retain the full interpretation and links to each original study.
