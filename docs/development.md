# Development Workflow

## Local setup

Use Python 3.12.

From the root of the project:

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -e .
```

Run the unit tests:

```bash
env PYTHONPATH=src .venv/bin/python -m unittest discover -s tests/unit -v
```

## Start an implementation task

Update `main` before creating a branch:

```bash
git switch main
git pull --ff-only
git switch -c <issue-number>-<short-name>
```

Then:

1. Follow the module boundary defined in `docs/module-interfaces.md`.
2. Use the shared records from `src/spark_llm_summarization/models.py`.
3. Implement the task.
4. Add or update unit tests.
5. Run the unit tests locally.
6. If the task requires a real model, tokenizer, or dataset, run the host integration test on `ecetesla1`.
7. If correctness depends on Spark executors or GPUs, run the shared-cluster integration test.
8. Open a pull request and include the validation commands and results.
9. Merge after review and successful tests.

See `docs/testing.md` for the required validation level.

## Working before a dependency is merged

A task may depend on another implementation that is still in progress.

Do not copy code or temporary outputs from another developer's branch.

Instead, use the shared interface defined in `docs/module-interfaces.md` and create synthetic test inputs using the expected record types.

For example, merge logic can be developed and tested with synthetic `ChunkSummary` records before #17 Qwen inference is merged.

Reusable synthetic test inputs belong under:

```text
tests/fixtures/
```

## After a dependency is merged

Update your branch with the latest `main`:

```bash
git switch main
git pull --ff-only
git switch <your-branch>
git rebase main
```

Replace synthetic integration points with imports from the merged project module and rerun the relevant tests.

Do not depend on another developer's temporary files or generated intermediate pipeline outputs. Tasks communicate through the shared project modules and record types.

## Cluster testing

Use the shared Spark cluster only when the test requires Spark or GPU execution.

Submit your current branch to the existing cluster. Do not start separate Spark masters or workers.

See:

- `docs/testing.md` for testing requirements;
- `docs/cluster.md` for cluster setup and job submission.
