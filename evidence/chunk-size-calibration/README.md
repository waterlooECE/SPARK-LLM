# Chunk-size calibration

Campaign `a31640d86c125785f556` contains ten complete-document calibration runs
on 16 disjoint reports, covering 204,312 source tokens. Each of five chunk sizes
is checked at tensor widths one and two, using three GPUs and token-balanced
placement with K=12. Merges remain scalar and the output allowance is 256 tokens.
There is one repetition per condition; these are feasibility checks, separate
from the measured study.

All ten runs pass source coverage and graph validation, with no failed or
retried Spark tasks or GPU sampling errors. The highest observed PyTorch reserved
peak is 6.90 GiB. Reserved memory includes allocator caching and is not total
device memory. The separate [synthetic capacity screen](../chunk-size-capacity/README.md)
checks maximum input and output lengths.

| Source chunk tokens | Chunk calls | Merge calls | Full width-two chunk batches |
|---|---|---|---|
| 2,048 | 109 | 12 | 84.7% |
| 4,096 | 59 | 8 | 78.8% |
| 8,192 | 37 | 8 | 85.0% |
| 12,288 | 26 | 5 | 62.5% |
| 16,384 | 24 | 4 | 50.0% |

Larger chunks reduce the number of inference calls and generated tokens, while
batch occupancy varies with the source-derived graph. Runtime contrasts therefore
describe a whole-pipeline tradeoff. One repetition in ascending size stages does
not establish repeatable speedups. All five sizes are retained for the repeated
comparison, without selecting conditions by favorable calibration timing.

All 13 declared output comparisons pass structural checks but change some final
summary text. Their output-preservation decisions are inconclusive. ROUGE-1/2/L
measure reference overlap; these checks do not establish factual accuracy or
quality equivalence.

## Retained evidence

`campaign.tar.gz` preserves the original attempts and frozen inputs, including
source and summaries. `control.tar.gz` contains the completed controller log,
per-run transfer receipts and pre-run pool checks. Pool checks are snapshots,
not continuous evidence of absent interference. `quality.tar.gz` preserves the
offline evaluator's outputs and source. All archives have SHA-256 companions
and internal per-file manifests.

`runs.csv` exposes the observed timing, work and memory figures. `review.json`
records the feasibility decision and diagnostics from the frozen
`experiments.study_diagnostics.run_observation` implementation.
`review-provenance.json` binds those records to the export and quality inputs.
The observation builder is retained inside the campaign source.

## Reproduce locally

From the repository root after `make setup`, use new output directories:

```bash
saved=evidence/chunk-size-calibration
work=results/chunk-size-calibration-reproduction
.venv/bin/python scripts/bundle_results.py extract \
  "$saved/campaign.tar.gz" --output "$work/campaign"
campaign="$work/campaign"
PYTHONPATH="$campaign/source/src" .venv/bin/python \
  "$campaign/source/scripts/export_results.py" \
  --campaign "$campaign" --output "$work/export"
PYTHONPATH="$campaign/source/src" .venv/bin/python \
  "$campaign/source/scripts/validate_summaries.py" \
  --campaign "$campaign" --requirements "$saved/required-pairs.json" \
  --output "$work/quality"
cmp "$saved/quality-report.json" "$work/quality/quality-report.json"
```

The quality command returns exit code 3 for inconclusive output preservation.
This is the recorded decision, not a quality pass. The commands use saved local
outputs and do not require Spark, server access or model inference.
