# Workload size and reduced weak scaling

Campaign `146fc453b9c1518ee06b` contains 30 accepted runs across ten conditions,
with repetitions 1–3. The final stopped bundle was collected on November 1,
2026. The 16/32/48-report size comparison at p=3,K=12 and reduced weak scaling
at N=16p,K=4p share six N48,p3 runs. Do not count that overlap twice.

`campaign.tar.gz` preserves the original campaign, including frozen source,
inputs and all 31 attempts. The quota-interrupted attempt is retained;
`r003-n16-a-p1-b1/attempt-0002` is the explicitly accepted retry.
`control.tar.gz` retains collection receipts and pre-run checks. Neither archive
contains model weights, installed environments or a full dataset cache.
Archive sidecars and internal manifests bind the payload bytes by SHA-256.
Expanded working copies belong under ignored `results/`.

`analysis.json` and the CSV files are checked, derived measurements for
inspection and plotting. `run-register.csv` maps every accepted observation to
its raw timing/configuration members inside the archive. Quality checks cover
all 15 declared A/B pairs and preserve identical final text. `rerun-review.csv`
retains every condition, without excluding fast or slow valid observations.
The interrupted attempt is not a benchmark repetition.

## Reproduce locally

After `make setup`, run from the repository root in a new workspace:

```bash
saved=evidence/workload-scaling
workspace=results/workload-scaling-reproduction

.venv/bin/python scripts/bundle_results.py extract \
  "$saved/campaign.tar.gz" --output "$workspace/campaign"
.venv/bin/python scripts/bundle_results.py extract \
  "$saved/control.tar.gz" --output "$workspace/control"

PYTHONPATH="$workspace/campaign/source/src" .venv/bin/python \
  "$workspace/campaign/source/scripts/export_results.py" \
  --campaign "$workspace/campaign" --output "$workspace/export"
PYTHONPATH="$workspace/campaign/source/src" .venv/bin/python \
  "$workspace/campaign/source/scripts/validate_summaries.py" \
  --campaign "$workspace/campaign" --output "$workspace/quality" \
  --requirements "$saved/quality-requirements.json"

.venv/bin/python "$saved/analysis-source/analyze.py" \
  --campaign "$workspace/campaign" --export "$workspace/export" \
  --quality "$workspace/quality" --control "$workspace/control" \
  --output "$workspace/diagnostics"
```

Quality validation returns exit zero. Compare the regenerated `analysis.json`
and scientific CSV files with this checkpoint. Provenance path strings and the
analyzer's own source path depend on the workspace; scientific values do not.
The saved exporter and quality implementation use the campaign's frozen source.
Do not replace it with a newer inference checkout.

To regenerate publication assets without extraction, run:

```bash
.venv/bin/python research_review/report/figure_sources/prepare_workload_scaling.py
.venv/bin/python research_review/report/build_report.py
```

The [selected-document build instructions](../../research_review/README.md)
cover the other figures and the editable PowerPoint. See the
[findings](../../docs/findings.md#workload-size-and-reduced-weak-scaling) for
interpretation. This study uses different source reports from the principal
high profile. Its limited weak scaling does not establish performance beyond
three GPUs, and the size sweep does not identify a universal break-even point.
