# Automatic 14B benchmark after the calibration screen

The user authorized a matched 14B benchmark and automatic continuation after
the pilots and required validation on November 16. The
[specification](../../configs/experiments/nebula/input-shape-14b.toml) retains
the 1.5B/7B design: eleven input shapes, three timing repetitions, the same
ordered 500 reports and 45 required output comparisons. FP16/SDPA, natural
EOS, the 1,024-token output cap, the 31,687-token merge limit, K=12, two reports
in flight, FIFO batching and scalar merges remain fixed. Only the pinned
model identity and its tokenizer/asset bindings change.

The 24 calibration reports remain disjoint from the 500 evaluation reports.
Pilot times are kept separate from the benchmark measurements. Each model
retains its own scalar timing baseline and original quality verdicts.

## Saved state and source

`results/quality-review/nebula-followup-active.json` identifies the existing
three-pilot screen. `results/quality-review/nebula-14b-benchmark-active.json`
identifies the separately captured continuation, frozen campaign and server
checkpoint directory. Inspect both records when maintaining the pipeline.
The 32B operation remains intentionally paused and requires a separate request.

`scripts/prepare_nebula_14b_benchmark.py` freezes the benchmark using the
three-pilot screen's retained inference source. It verifies every condition
against both completed smaller-model cohorts and verifies the ordered source,
reference and token-count records. The continuation controller has a separate
source snapshot and checksum manifest. Existing campaigns and running pilots
are never patched.

## Automatic sequence

1. Wait for the original 14B coordinator to finish all three pilots, their
   output/ending analyses and six verified archives, then release its locks.
   A failed, paused or inactive screen with an uncertain outcome blocks the
   continuation. Recheck the original completed 1.5B/7B predecessor gate.
2. Validate accepted pilot attempts, source/result hashes, physical GPU identity
   and compatible capacity evidence. Preserve an immutable handoff receipt.
3. Check current host RAM, account quota and filesystem space. The recorded
   guard retains an 8 GiB reserve plus a 12 GiB benchmark storage allowance;
   this is an engineering allowance informed by the completed 7B collection,
   not a measured 14B storage requirement. An expected resource wait does not
   authorize cleanup or interruption of another user's work.
4. Complete the normal eleven-condition admission. Reuse the two capacity
   results and three pilots only after exact configuration, calibration,
   software and terminal queue checks pass. Copy their bytes into the new
   admission evidence with source/copy hashes and original receipts. Run the
   separate model smoke check, four remaining scalar capacity checks, eight
   remaining 24-report pilots and all eleven actual-manifest CPU preparation
   checks. All GPU work uses `gpu-submit`.
5. Require full GPU/capacity compatibility and complete pilot validation, then
   capture the queue controller through the standard admission procedure.
   Recheck bindings, resource guards and unchanged predecessor results.
6. Start the standard server-hosted workflow with analysis enabled. Execute
   the 33 pending runs in the frozen order, retaining a verified checkpoint
   after each accepted run. Finish the full audit and all 45 declared output
   comparisons. The Mac can disconnect while the server coordinator runs.

The screen's output analysis verifies completed processing and records
automated measurements; it does not establish factual consistency or human
quality preservation. No new quality threshold is invented for this handoff.
An existing inconclusive verdict retains that classification. Benchmark
completion requires the existing acceptance, checkpoint, audit and workflow
contracts, including the documented interpretation of analysis exit code 3.

## Failure and recovery

The continuation uses its own operation lock and records an exclusive benchmark
launch intent. An active benchmark workflow is monitored without another
launch. Unresolved accepted work or a previous launch without a resolved
workflow blocks execution. A failed admission or experiment stops for review;
there is no automatic experiment retry, batch reduction or skipped condition.

Follow the [hourly maintenance procedure](server-controller.md#hourly-maintenance-and-recovery)
for a diagnosed infrastructure incident. Preserve failed attempts and receipts,
validate the repair, and apply the durable one-retry limit. Keep cloud uploads
and automatic cleanup disabled on Nebula. Record operational transitions in the
active operation and keep remaining tasks in root [TODO](../../TODO.md).
