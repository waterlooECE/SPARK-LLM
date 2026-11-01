# Development workflow

Use the pinned Python environment and setup commands in the [README](../../README.md).
See the [architecture](../architecture.md) for component boundaries.

Follow the [code style guide](code-style.md) for every code change. Readability,
including blank lines between logical blocks, is part of normal implementation
and review; it does not require a separate request. For documentation, use
familiar vocabulary while preserving technical terms, the meaning of claims and
the sentence structure needed to explain them. State expected and measured
behavior without suggesting which result the reader should prefer.

Run `make lint` and the relevant tests before sharing code changes. `make setup`
installs the pinned lint dependency group for local development and CPU CI.

Implementation belongs under `src/spark_llm_summarization/`. Keep command-line
entry points under `scripts/`, correctness checks under `tests/`, and campaign
execution and comparison logic in the `experiments` package. Share record types
from `models.py` and configuration validation from `config.py`.

The folder under `src/` provides the Python package name. Drivers and Spark
workers use the same package imports. Setuptools and the Spark source archive
both use this layout.

Update the relevant unit checks when behavior changes. Use fixtures for checks
that do not need a real dataset, tokenizer or model. Run host integration checks
when those dependencies matter, and shared-cluster checks when behavior depends
on Spark executors or GPUs. The [testing guide](testing.md) describes those checks.

Keep generated inputs, run artifacts and temporary working files in ignored
`data/`, `results/` or `tmp/` directories. Keep personal configuration in ignored
`configs/local*.toml` files. Save source snapshots and resolved configuration
through the experiment runner rather than copying another developer's outputs.
Keep old working versions in ignored `local/archive/`.

Changes to package paths or implementation affect source hashes. Existing frozen
campaigns retain their saved source. Freeze a new campaign to use the changed
implementation; see the [runner guide](experiment-runner.md).

Use the existing shared Spark cluster for integration checks. Follow the
[cluster guide](../cluster.md) for coordination and submission. Do not start a
separate Spark master or worker pool for development.
