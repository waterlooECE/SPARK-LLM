# Estimated-compute placement

Campaign `227ec603ab2b17f4d49c` contains nine accepted A/B/C runs, with three
repetitions per policy. It uses the original high workload: 48 reports,
488,256 source tokens, three GPUs, K=12 and scalar FP16. Each run performs
262 chunk calls and 45 merges, generating 63,533 tokens. All nine declared
output comparisons preserve identical final summaries. These are fresh controls,
separate from earlier A/B timing cohorts.

C improves native partition-task balance but has no consistent runtime gain
over B. Its paired C/B savings are +0.70%, +0.93% and -2.01%. Assignment takes
3.44–3.59 ms for C versus 0.61–0.70 ms for B. Worker completion tails vary across
repetitions. All timings remain included, with no mandatory rerun or exclusion.
The [calibration checkpoint](../compute-cost-calibration/README.md) retains the
separate fitting/held-out measurements and the qualified prediction screen.

## Retained records

- `campaign.tar.gz` contains the raw attempts with frozen source, inputs and
  assignments. Its manifest and SHA-256 companion check the original bytes.
- `control.tar.gz` retains nine linked pre-run pool checks, transfer receipts
  and the completed controller log. Pool checks are snapshots, not continuous
  proof of absent interference.
- `quality.tar.gz` retains the offline evaluator's complete output and source.
  `quality-report.json` is a convenient copy of its acceptance decisions;
  `required-pairs.json` declares all nine comparisons.
- `analysis.json`, `runs.csv` and `rerun-review.csv` join timing, worker tails
  and overhead using the existing offline diagnostic definitions.
  `analysis-provenance.json` binds their inputs and output hashes.
- `analysis-source.tar.gz` retains the offline analysis implementation separately
  from the benchmark's frozen inference source. `export-provenance.json` records
  the frozen exporter used for the initial review.

Model weights, installed environments and full corpus caches are excluded.

## Reproduce locally

From the repository root after `make setup`, use a new workspace:

```bash
saved=evidence/estimated-compute
work=results/estimated-compute-reproduction
.venv/bin/python scripts/bundle_results.py extract \
  "$saved/campaign.tar.gz" --output "$work/evidence/estimated-compute"
campaign="$work/evidence/estimated-compute"
PYTHONPATH="$campaign/source/src" .venv/bin/python \
  "$campaign/source/scripts/export_results.py" \
  --campaign "$campaign" --output "$work/estimated-compute-export"
PYTHONPATH="$campaign/source/src" .venv/bin/python \
  "$campaign/source/scripts/validate_summaries.py" \
  --campaign "$campaign" --requirements "$saved/required-pairs.json" \
  --output "$work/estimated-compute-quality"
.venv/bin/python scripts/bundle_results.py extract \
  "$saved/analysis-source.tar.gz" --output "$work/analyzer"
PYTHONPATH="$work/analyzer/src" .venv/bin/python \
  "$work/analyzer/scripts/analyze_compute_policy.py" \
  --analysis-root "$work" --output "$work/diagnostics"
cmp "$saved/analysis.json" "$work/diagnostics/analysis.json"
cmp "$saved/runs.csv" "$work/diagnostics/runs.csv"
cmp "$saved/rerun-review.csv" "$work/diagnostics/rerun-review.csv"
```

The exporter and quality commands revalidate the copied campaign. The analyzer
requires all nine matched runs, fixed work and passed output-preservation
decisions. It uses no post-hoc quality threshold or timing exclusion.

`make publication-assets` generates the compute-placement figure and shared
editable chart values from this checkpoint. The [paper guide](../../docs/report/how-to.md)
and [presentation guide](../../docs/presentation/README.md) give the build commands.
