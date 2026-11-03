# Compute-cost calibration

Campaign `67da6578b4761d0196f3` contains six accepted scalar FP16 calibration
runs: three fitting runs and three held-out runs, each processing four reports.
These are calibration measurements, separate from the 120 accepted benchmark
runs. The original fit/held-out split is unchanged and excludes the evaluation
sources.

[`campaign.tar.gz`](campaign.tar.gz) retains raw measurements with the frozen
source and inputs. Its internal manifest checks every payload file, and the
SHA-256 companion checks the archive. [`control.tar.gz`](control.tar.gz) retains
the pool checks, local verification receipts and three-host real-model smoke.
Model weights and installed environments are excluded.

[`model.json`](model.json) and [`screen.json`](screen.json) reproduce exactly
from these runs. The [review](review.md) explains the residuals and the decision
to prepare a targeted A/B/C comparison. [`review.json`](review.json) and
[`held-out-documents.csv`](held-out-documents.csv) retain its calculations.
[`held-out-repetitions.csv`](held-out-repetitions.csv) reports each repetition;
[`analysis-provenance.json`](analysis-provenance.json) records hashes and formulas.
Prediction error and predicted partition demand do not establish job speedup.

## Reproduce locally

Run `make setup` from the repository root, then use a new workspace:

```bash
saved=evidence/compute-cost-calibration
workspace=results/compute-cost-calibration-reproduction
.venv/bin/python scripts/bundle_results.py extract \
  "$saved/campaign.tar.gz" --output "$workspace/campaign"
campaign="$workspace/campaign"
PYTHONPATH="$campaign/source/src" .venv/bin/python \
  "$campaign/source/scripts/screen_compute_cost.py" fit \
  --runs "$campaign"/attempts/r*-cost-fit/attempt-0001/result \
  --output "$workspace/model.json"
PYTHONPATH="$campaign/source/src" .venv/bin/python \
  "$campaign/source/scripts/screen_compute_cost.py" screen \
  --model "$workspace/model.json" \
  --validation-runs "$campaign"/attempts/r*-cost-validation/attempt-0001/result \
  --targets "$saved/target-high.json" --partitions 12 --seed 42 \
  --output "$workspace/screen.json"
cmp "$saved/model.json" "$workspace/model.json"
cmp "$saved/screen.json" "$workspace/screen.json"
```

The target is the original high-variability workload, identified by manifest
hash `9a3b33bea9599123d066da43828e73cbbe0965ed6daa7ffcde19d754bc1bffb4`.
It differs from the 48-report workload-size family member. Fitting uses only the
fitting runs; held-out observations do not refit the model. The four held-out
documents provide 12 repeated observations.
