# Single-GPU input-shape results

Campaign `2d503ecb2eccc4fdb76b` contains 33 accepted runs: eleven conditions,
three timings each, on the same 500 natural reports. Qwen2.5-1.5B-Instruct
uses one RTX PRO 6000 Blackwell Max-Q GPU, FP16/SDPA, placement B and K=12.
The two-report FIFO window, scalar merges and 256-token generation cap stay fixed.

The arms compare 2,048-token chunks at widths 1/2/4/8/12/15 with scalar
chunk limits 2,048/4,096/8,192/16,384/24,576/30,720. They share one baseline.
All 45 declared output pairs pass structural checks and change text. Relative
output preservation remains inconclusive; ROUGE is reference overlap.

- `analysis.json` retains every timing, measured work, resource aggregate,
  ROUGE-1/2/L mean and paired quality difference.
- `receipts.json` retains timing/configuration/worker-identity records and
  the original metrics' work aggregates. Large trace arrays are excluded.
- `plan.json` and `requirements.json` preserve the original scientific controls
  and required comparison pairs byte for byte.
- `manifest.json` binds these inputs to their original analysis and receipt
  hashes, and identifies the complete local snapshot archive by SHA-256.

These compact records regenerate the publication without raw archives:

```bash
./scripts/study publication assets
```

The [evidence map](../../docs/report/evidence-map.md#nebula-input-shape-e22)
links figures and tables to these records. The heavy snapshot remains in local
experiment storage. The optional `scripts/retain_nebula_results.py` command
repeats the original selection from a completed snapshot, its analysis directory
and its archive into a new directory; `--help` lists those inputs.

The separate [saved-summary review](quality-review/README.md) adds final-call
ending counts and source-checked examples. It preserves the original campaign,
quality scores and acceptance decision.
