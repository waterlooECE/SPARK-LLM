# Larger natural-workload placement study

Campaign `f072c4787eaccd04933e` contains 54 accepted jobs: three 1,000-report
natural draws, equal-count/token-balanced placement, K=3/12/48, and three timing
repetitions. Every job uses three GPUs, FP16 Qwen2.5-1.5B-Instruct, 2,048-token
chunks and maximum chunk width four. The draws overlap; their union contains
2,808 reports. This is a fixed-resource placement study, not strong scaling.

## Retained measurements

- `tables/` preserves the original run, worker, phase, paired-policy and attempt
  CSVs. No accepted timing is excluded. Two interrupted attempts remain recorded.
- `plan.json` and `inputs/` preserve the frozen design, workload manifests,
  configurations and analysis rules. Accepted monotonic timing receipts are
  retained under `attempts/`.
- `quality.json` preserves run means, all 63 declared comparisons and their
  acceptance decisions. `document-scores.jsonl` stores document IDs, summary
  hashes and ROUGE-1/2/L F1 once per condition. Each condition's three repetitions
  produced identical hashes and scores; their values are stored once.
- `audit.json` records the completed full campaign audit. `manifest.json` binds
  retained bytes to the original analysis and raw bundle hashes.

All 63 comparisons pass structural validation and change final text. Output
preservation is inconclusive. ROUGE measures reference overlap, not factuality.

## Regenerate publication results

From the repository root:

```bash
make publication-assets
make report
make check-publication
```

These commands use the compact records and need no raw archive or GPU access.
The plotting and calculation sources are
[`publication/af.py`](../../src/spark_llm_summarization/publication/af.py).

The raw bundle and completed offline analysis have download-verified copies at
`gdrive:results/af-natural-20261103/f072c4787eaccd04933e/complete`.
The [Google Drive receipt](cloud-backup-google-drive.json) records their hashes
and verification.

The original 1.25 GiB raw bundle is retained outside Git. It includes summaries
and traces needed for fresh scoring or raw execution revalidation. Compact
records reproduce the published calculations; they do not replace that raw
validation. For a completed, locally audited copy, the retention command is:

```bash
.venv/bin/python scripts/retain_af_results.py \
  --study PATH_TO_STUDY --analysis PATH_TO_COMPLETED_ANALYSIS \
  --audit PATH_TO_FULL_AUDIT --output NEW_EVIDENCE_DIRECTORY
```

The destination must be new. The command verifies the completed audit and export
hashes, then copies selected records without changing the campaign.
