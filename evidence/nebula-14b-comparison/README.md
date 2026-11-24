# Matched 1.5B, 7B and 14B results

The [comparison](comparison.json) uses accepted Qwen2.5-14B-Instruct runs on the
same eleven input shapes, ordered 500 GovReport documents and physical GPU as
the [retained 1.5B and 7B comparison](../nebula-model-comparison/README.md).
The [manifest](manifest.json) records the local snapshot and binds the compact
data to the server's acceptance evidence and checksum-verified transfer.
The snapshot keeps accepted runs, checkpoint receipts, original retry history
for those runs and the frozen inputs.

Run `scripts/analyze_nebula_14b_snapshot.py --help` for the offline analysis
inputs. Give it the snapshot directory, the verified study tree within it, the
verified 1.5B study copy and a new output directory. It reads the older model
timings and stopping screens from the retained comparison.

Job time, work and allocator reserve use condition medians. For speedup, first
divide the same model and repetition's scalar baseline time by the condition's
job time, then summarize those paired ratios. The range is an observed minimum
and maximum.

Final cap counts come from the recorded final logical call for each report.
ROUGE-L F1 and cap counts describe reference overlap and stopping behavior.
Identical outputs within a condition provide one summary set regardless of
the number of timing repetitions.
