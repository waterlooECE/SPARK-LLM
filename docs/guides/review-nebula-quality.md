# Review saved Nebula summaries locally

This procedure prepares a source-grounded comparison of the completed 1.5B and
7B cohorts at 2,048×1, 2,048×15 and 30,720×1. It reads local accepted outputs
without contacting a server, downloading a model or running inference. It
preserves the original measurements and inconclusive quality verdicts.

The [review protocol](../../configs/experiments/nebula/model-quality-review.json)
separates unsupported claims, important omissions and incomplete endings.
[SummEval](https://aclanthology.org/2021.tacl-1.24/) motivates evaluating several
quality dimensions alongside automated metrics.
[FRANK](https://aclanthology.org/2021.naacl-main.383/) motivates source-grounded
error evidence rather than a single factuality label. Research on
[manual evaluation design](https://aclanthology.org/2021.eacl-main.160/) motivates
recording reviewer assignments and respecting grouped observations. The sample
size, strata, rating labels and ending assessment here are project-specific
choices, not a validated GovReport instrument.

## Fixed design

Rank the same 500 reports by source-token count, breaking ties by document ID.
Split the ordered list into three strata of 166, 167 and 167 reports. Select
ten per stratum using the declared deterministic seed and hash ranking, without
using summary text, quality scores or stopping flags. Select two of those ten
reports per stratum for independent second review using a separate hash ranking.
Equal token counts can cross a rank boundary; the ID rule makes this explicit.

The first reviewer receives all six model/shape cases for each of 30 reports,
giving 180 masked cases. A different reviewer receives all six cases for each
of the six preselected reports, giving 36 second ratings in a different order.
The export verifies accepted output hashes and requires identical selected text
in all three timing repetitions before using repetition one. These are 30 paired
report samples, not 180 independent reports or three independent quality samples
per timing condition.

The November 16 packet is recorded by
`results/quality-review/nebula-model-quality-active.json`. Its 180 cases contain
160 distinct report/summary texts. Identical texts remain masked cases in the
balanced design; their repetitions do not increase the independent sample size.
The sample, rubric and analysis plan were frozen before summary extraction for
this review. Aggregate runtime, ROUGE and stopping analyses already existed;
this is a prospective annotation protocol, not preregistration of an unseen
experiment. No annotations or quality conclusions are supplied by preparation.

## Prepare a separate packet

Use the [completed local comparison](compare-nebula-models.md) and its original
verified study copies. From the repository root:

```bash
small=results/experiments/nebula-input-shape-20261108T202128086231Z/snapshots/20261111T113943Z
large=results/experiments/nebula-input-shape-7b-20261108T202145290172Z/snapshots/20261116T152433Z

.venv/bin/python scripts/prepare_quality_review.py \
  --comparison evidence/nebula-model-comparison/comparison.json \
  --small-study "$small/runs" \
  --large-study "$large/runs" \
  --output results/quality-review/another-model-quality-review
```

The destination must be new. The tool writes a sample/protocol freeze receipt
before loading summary text, verifies source/reference hashes and accepted
outputs, and rechecks used inputs before completing the export. A changed or
uncertain input stops preparation and leaves its failure record. Never edit
retained campaign files to make an export pass.

## Review the prepared packet

1. Open `source-anchors/index.html` in a local browser. This file contains the
   30 full sources and their references, without generated summaries. Record up
   to five central findings per report, each with a supporting source quote.
   Use the source as the authority; the reference is a guide rather than an
   exhaustive or infallible coverage target. Freeze and preserve the resulting
   findings JSON before opening the masked summaries. Later amendments need
   separate records and reasons rather than replacing the original findings.
2. Give each reviewer only their own `reviewer-a/` or `reviewer-b/` directory,
   the shared frozen findings JSON, and these instructions. Keep `private/`,
   `protocol.json` and the answer key with the review administrator. Do not
   reveal model/configuration labels or the other reviewer's ratings. Masking
   hides labels; writing style may still suggest a system identity.
3. Open the reviewer's `index.html` and import the frozen findings JSON. Rate
   coverage of each finding and the three dimensions separately. Record exact
   summary/source evidence for errors and explain uncertain judgments. Assess
   the ending from the text; punctuation or an unseen token cap alone cannot
   establish truncation. Do not infer factual accuracy from ROUGE.
4. Download a draft before closing the page. Restore that JSON to continue.
   These files work offline and send no text or ratings anywhere. A downloaded
   draft is the saved work; the form does not depend on browser storage.
5. Preserve both independent reviews before revealing the answer key. Keep
   original ratings, disagreements and any later adjudication separately.
   Report uncertain and missing ratings explicitly, with denominators.

The HTML tool requires frozen findings before showing summary text. Masking is
a review procedure rather than access control: the packet files still contain
the texts. Source preparation and summary rating should follow the sequence
above. Only actual reviewer annotations count as completed review; blank fields
and tool-generated preparation are not human judgments.

## Analysis and provenance

Report the three dimensions separately. Weight source-length strata by their
fractions of the fixed 500-report cohort. For paired differences, the protocol
specifies a stratified report bootstrap that keeps all six cases together:
10,000 replicates, seed 20261116, and 95% percentile intervals. Report exact
agreement and disagreement tables on the six double-reviewed reports. This
small subset does not establish population-level reviewer reliability. No
equivalence, noninferiority or combined quality-pass threshold is declared.

Keep any targeted cap-hit or unusual-output inspection outside the sampled
estimates. Automated scores can supplement the review, retaining evaluator
coverage and truncation limits; ROUGE alone does not establish factual
consistency. Claims remain limited to the sampled outputs and fixed cohort.

`private/sample.json` binds report IDs, source/reference hashes, strata and the
second-review selection. `private/answer-key.json` binds each masked case to its
model, shape, text hash and three verified accepted attempts. `provenance.json`
records input, implementation and output hashes. Preserve these prepared files
unchanged; save annotations as separate downloaded files. Remaining work belongs
in the root [TODO](../../TODO.md).
