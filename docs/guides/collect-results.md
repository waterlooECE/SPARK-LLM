# Collect, verify and inspect results

Use this procedure for a stopped registered study, including work run from
another computer. You need its identifier, the matching personal connection
settings and enough local space for an archive and extracted snapshot. Run the
commands from your local repository root after [local setup](install.md).

The checkpoint controller already collects each run during execution. A manual
collection is useful when you need a whole-study snapshot or results that are
not in your local checkpoints. Do not collect while a controller or final
analysis workflow is active.

1. [Select the prepared or existing study](reproducing-experiments.md#select-a-prepared-or-existing-study),
   then check its local and remote state:

   ```bash
   ./scripts/study status "$study"
   ./scripts/study status "$study" --remote
   ```

   Confirm that Spark jobs, samplers and other writers have stopped. If execution
   was interrupted, follow [run recovery](run-experiments.md#investigate-interrupted-or-failed-work)
   before starting more work. A free local lock alone does not establish this.

2. Collect the study:

   ```bash
   ./scripts/study collect "$study"
   ```

   Collection creates a new server bundle, copies its archive and checksum, and
   verifies archive and member bytes before extracting a local snapshot. Failed
   and unfinished attempts remain in the snapshot. If verification fails, inspect
   the transfer and storage error; the new snapshot is not published as evidence.

3. Inspect the collected `evidence/` snapshot under
   `LOCAL_STUDIES_ROOT/<study-directory>/`. Use the paths printed by `plan` to
   confirm the selected root. The
   [storage reference](../reference/execution.md#study-identifiers-and-result-storage)
   locates working checkpoints, bundles, snapshots and analysis outputs.

   This study's `evidence/` points to a raw snapshot. The repository's
   `evidence/<checkpoint>/` holds selected records used by findings and
   publications. Existing working campaigns are preserved during collection;
   their preview counts may be older than the snapshot you just collected.

4. Check each campaign's frozen `plan.json` and its report in the chosen copy.
   Compare accepted runs with the planned order, and inspect failed, excluded,
   interrupted or pending attempts. Use the
   [run and attempt definitions](../reference/execution.md#study-identifiers-and-result-storage)
   when counting repetitions.

   Attempt records are under
   `<campaign>/attempts/<run-id>/attempt-000N/`. Check the command and driver log,
   then the result's acceptance and analysis records. The
   [measurement reference](../reference/measurements.md#timing-and-acceptance)
   explains those markers. Archive integrity does not establish scientific
   completeness or output preservation.

For an additional integrity check, set `local_study` to the collected study's
actual path and run locally:

```bash
local_study=/absolute/path/to/collected-study
.venv/bin/python scripts/bundle_results.py verify \
  "$local_study/bundles/study.tar.gz" --directory "$local_study/evidence"
```

This must return zero. Follow the [bundle procedure](result-bundles.md#store-the-evidence)
for backup and retention before removing any completed expanded copy.

Continue with [figures and tables](result-exports.md). If working checkpoints and
snapshots differ, use the [analysis source-selection reference](../reference/study-cli.md#analyze-collected-results)
to review which copy is analyzed.
