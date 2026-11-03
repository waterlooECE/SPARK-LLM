# Larger scalar-input calibration

Campaign `526e2bea83affc21ada7` contains 4 accepted configurations, one timing
per condition on the same sixteen disjoint calibration reports (204,312 source
tokens). Runs use policy B, three GPUs, twelve partitions and FP16. These are
calibration observations, outside the 156 accepted benchmark runs.

`analysis.json` and `runs.csv` retain full-precision observations and output
comparisons. All 3 required pairs pass structural validation but change
text; relative preservation remains inconclusive. `original/` contains unchanged
frozen plans, input configurations and original accepted timing receipts.
`manifest.json` binds these records and identifies the complete local raw bundle.
It excludes datasets, model files and repeated source copies from this compact
publication record. Raw bundles remain in ignored local storage.

The [input-volume guide](../../docs/guides/input-volume.md) explains the
comparison and offline analysis. [Publication generation](../../docs/report/how-to.md)
recreates figures and tables from these checked compact inputs without raw
archives, inference or server access.
