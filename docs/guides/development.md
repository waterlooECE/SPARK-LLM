# Make and check a code change

Start from a checkout with [local setup](install.md) complete. Run the commands
below on your local machine from the repository root. Unit tests use fixtures
without model downloads, server credentials or GPUs.

1. Inspect `git status` and the relevant diff before editing. Preserve work
   already in the checkout. Read the [repository instructions](../../AGENTS.md)
   and [code style](code-style.md), then find the affected component in the
   [architecture](../architecture.md).

2. Make the change in the appropriate location. Reusable implementation belongs
   in `src/spark_llm_summarization/`; command-line entry points belong in
   `scripts/`, and verification belongs in `tests/`. Use the existing record
   types and configuration validation rather than copying those contracts into
   another component. Review the complete function or logical unit you touched
   for readability.

3. Update relevant checks when behavior changes. During development, run a
   focused module, for example:

   ```bash
   .venv/bin/python -m unittest discover -s tests/unit -p 'test_batching.py' -v
   ```

   Fixtures belong in `tests/fixtures/`. For checks requiring real pinned assets
   or distributed execution, choose the relevant procedure in the
   [testing reference](testing.md#host-integration-checks).

4. Before sharing a code change, run:

   ```bash
   make lint
   make test
   ```

   Also run `make check-publication` when changing publication inputs, plotting,
   packaging or publication validation. Follow the [paper](../report/how-to.md)
   or [presentation](../presentation/README.md) procedure for publication edits.
   Documentation-only edits need link and whitespace checks; they do not
   require a pipeline run. Use
   `git diff --check` for edited tracked files, and check new files as well.

5. Review the diff and report which checks passed. A local unit test establishes
   only the behavior exercised by its fixture. Host checks cover real assets;
   shared-cluster checks cover Spark allocation, worker imports and GPU behavior.
   Run those only with the required resources and authorization. A passing unit
   suite does not establish real GPU or distributed execution.

Success means the change has the relevant passing checks and preserves existing
work and retained evidence. Review the patch before committing or sharing it.
If the changed implementation will be measured, next
[prepare a new experiment](prepare-experiment.md). Existing frozen campaigns
continue to use their saved source.

## Working files and documentation

Keep generated inputs and temporary outputs under ignored `data/`, `results/` or
`tmp/`. Personal development configurations belong in ignored
`configs/local*.toml` or `configs/local*.json`. Save source and resolved controls
through the experiment runner; retained campaign files are not working copies.
Keep remaining development tasks in the root `TODO.md`.

Follow the [documentation style](../../AGENTS.md#documentation-style). Update
shared definitions and procedures on their owning page, and link from other
guides. Keep task prerequisites and commands with the task; keep research
settings and findings in their research documents. The paper and presentation
still need the scientific context required to understand their claims.

Integration checks use the existing shared pool and the
[booking procedure](../cluster.md#booking-and-shared-cluster-rules). Do not start
another Spark master or worker pool for development.
