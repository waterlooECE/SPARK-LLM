# Experiment 5: execution policy on 1,000 reports

Proof-of-run records for Study 5 (issue #77): six accepted runs comparing
document-owned execution with independent chunks on the 1,000-report
high-variability workload. This folder keeps the original run logs, the final
result tables and checksums of the raw data. Raw traces, generated summaries and
complete bundles stay outside Git.

| Item | Value |
|---|---|
| Campaign ID | `0aa095636918156d9378` |
| Study instance | `large-execution-policy-20261111T032019193279Z` |
| Frozen source commit | `6eb67ab063c615467e8b22bcc732b8ccc42c1494` |
| Workload | High-variability 1,000-report manifest (10,163,860 source tokens) |
| Setup | Three RTX 3070 GPUs (ecetesla1, 2 and 4), K=12, Qwen2.5-1.5B-Instruct FP16, token-balanced placement |
| Repetitions | Three per condition, 2026-11-11 to 2026-11-12 UTC |

## Results

Positive saving favors independent chunks; the percentage is relative to the
paired document-owned time.

| Repetition | Document-owned (s) | Independent chunks (s) | Saved (s) | Saved (%) |
|---|---:|---:|---:|---:|
| 1 | 7,501.81 | 7,406.55 | +95.27 | +1.27 |
| 2 | 7,534.47 | 7,447.26 | +87.21 | +1.16 |
| 3 | 7,491.35 | 7,467.02 | +24.33 | +0.32 |

The median paired saving is 87.21 s (1.16%). The differences are of similar size
to the variation between repetitions of one condition, and three repetitions do
not establish a speedup or statistical significance. All 1,000 summaries are
identical between the paired runs ([quality report](tables/quality-report.md)).

## Attempt history

Times are UTC. Every attempt's log is under [`attempts/`](attempts/).

| Run | Attempt | Started | Finished | Outcome |
|---|---|---|---|---|
| r001-independent-chunks | 0001 | 11-11 03:22 | 05:26 | Accepted |
| r001-document-owned | 0001 | 11-11 05:27 | 07:33 | Accepted |
| r002-document-owned | 0001 | 11-11 07:35 | 09:41 | Accepted |
| r002-independent-chunks | 0001 | 11-11 09:44 | 11:29 | Failed at merge start |
| r002-independent-chunks | 0002 | 11-11 18:35 | 20:18 | Failed at merge start |
| r002-independent-chunks | 0003 | 11-11 20:53 | 22:58 | Accepted |
| r003-document-owned | 0001 | 11-11 23:03 | 11-12 01:08 | Accepted |
| r003-independent-chunks | 0001 | 11-12 01:13 | 03:18 | Accepted |

Both failures stopped at the first merge with `Independent stage lost its
initialized model process`: Spark 4.0.1 closes Python workers that stay idle for
one minute, and one GPU waited longer than that between its chunks and the merge
stage. From attempt 0003 onward, Spark used the worker-retention plugin from the
[server controller guide](../../docs/guides/server-controller.md), which extends
that timeout to 24 hours. [`worker-retention/validation.json`](worker-retention/validation.json)
records the GPU check run before resuming. The first three accepted runs did not
use the plugin, and the accepted r002-independent-chunks attempt ran outside its
original randomized position.

## Contents

| Path | Contents |
|---|---|
| `attempts/<run>/attempt-NNNN/` | Spark driver log, launch request and final status of each attempt |
| `workflow-logs/` | Controller log of each of the three controller sessions |
| `tables/runs.csv` | Per-run timing, throughput and ROUGE-L from the campaign report |
| `tables/execution-policy-pairs-compact.csv` | Paired timings and output checks; a column subset of the exported pair table |
| `tables/comparison-summary.csv`, `tables/stages.csv` | Exported comparison statistics and per-stage token and time totals |
| `tables/quality-report.md` | Summary validation and output-preservation decisions |
| `raw-checksums.sha256` | SHA-256 of the frozen plan, every raw bundle and the full pair table |

The raw bundles are in the study instance's `bundles/` directory on the study
operator's computer, with a server copy at
`ecetesla1:/home/z2si/spark-llm-runs/large-execution-policy-20261111T032019193279Z`.
Recompute their SHA-256 and compare with `raw-checksums.sha256` to confirm they
are the measured data.
