# Experiment 9 trace comparison across three models

The [analysis](analysis.json) uses 297 trace files from the 99 accepted
1.5B, 7B and 14B jobs on the same 500 ordered reports. The local analysis
verified the saved trace and attempt hashes, logical calls, physical batch
membership, token totals and generation timers against accepted results.
The [manifest](manifest.json) binds the export to the completed matched
comparison and the checked output files.

The source-length figures use ten bins of 50 reports. The analysis first
collapses the three timing repetitions per model, shape and report. Report
latency uses the same worker clock and Spark task. Generated tokens include
all chunk and merge calls. The 16,500 report-condition records reuse the
same 500 source documents.

At requested width 15, all three models average 9.36 calls per chunk batch
with 20.1% full batches. Scalar merges account for 37.8%, 45.5% and 36.1%
of generation timers for 1.5B, 7B and 14B. The longest scalar setting
reduces generated work by 79.1%, 80.6% and 83.1%, respectively, compared
with the short scalar baselines. Report intervals can overlap, and each
shared tensor batch contributes one generation timer.
