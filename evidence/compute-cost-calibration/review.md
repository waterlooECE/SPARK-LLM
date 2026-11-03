# Compute-cost calibration review

Six accepted calibration runs reproduce their fitted model and held-out screen exactly. The fixed split contains four fitting and four held-out documents, with three repetitions per role. All ten calibrated generation-source hashes match the current implementation.

Mean absolute prediction error is 2.607 s for compute cost and 10.041 s for source tokens. The 12 observations reuse four held-out sources; they are not 12 independent documents.

| Held-out document | Source tokens | Compute MAE (s) | Token MAE (s) |
|---|---:|---:|---:|
| CRS_R44388 | 10,023 | 0.074 | 0.619 |
| CRS_R45340 | 2,774 | 3.106 | 1.750 |
| CRS_RL34620 | 65,135 | 6.907 | 34.538 |
| GAO_GAO-10-852T | 4,936 | 0.340 | 3.256 |

Compute cost improves error on three of four documents. The 65,135-token report accounts for 92.9% of the total absolute-error reduction. Without it, MAE is 1.173 s versus 1.875 s. That report is also longer than any fitting report, so the largest gain concerns one extrapolated source. The shorter CRS_R45340 report is predicted less accurately by compute cost.

For the original 48-report high workload at K=12, C changes the token-balanced partition groups. Predicted maximum/mean generation work is 1.064 for C versus 1.102 for B (A: 1.463). The predicted maximum falls from 97.06 s to 93.73 s, a 3.43% reduction. These values sum estimated scalar generation work inside partitions. They do not model Spark dispatch, complete-job overhead or measured speedup.

The screen supports preparing one fresh A/B/C comparison on this exact target. It does not justify broader scaling or batching treatments. Three-GPU development validation is required before the nine randomized measured runs. Earlier A/B timings are not substituted for fresh controls.

The retained model and screen contain per-run residuals, source identities and all placement assignments. `review.json` and `held-out-documents.csv` provide the compact calculations. The existing screen command reproduces the primary evidence from the six result directories; the checkpoint README gives portable commands.
