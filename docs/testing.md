# Testing Workflow

## Testing levels

Use the lowest testing level required for the behavior being changed.

### 1. Local unit tests

Use for deterministic Python logic that does not require Spark, a GPU, or external model/dataset downloads.

Examples:

- record contracts;
- chunking;
- equal-count partitioning;
- token-balanced partitioning;
- merge grouping/order logic with a fake summarizer.

Run the full unit suite from the root of your `SPARK-LLM` clone:

```bash
env PYTHONPATH=src .venv/bin/python -m unittest discover -s tests/unit -v
```

Run one test module while developing:

```bash
env PYTHONPATH=src .venv/bin/python -m unittest tests.unit.test_<module> -v
```

Every implementation PR must include unit tests for behavior that does not require the shared cluster.

### 2. Host integration tests

Use when a component requires a real dataset, tokenizer, model, or other external dependency but not distributed Spark execution.

Run host integration tests from your `SPARK-LLM` clone on `ecetesla1`.

Use the repository virtual environment explicitly:

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -e .
env PYTHONPATH=src .venv/bin/python -m unittest <test-module> -v
```

Examples:

- loading the pinned GovReport revision;
- loading the pinned Qwen tokenizer;
- validating the pinned model/tokenizer configuration without distributed execution.

### 3. Shared-cluster integration tests

Use when correctness depends on Spark executor behavior, GPU resource assignment, package distribution, or persistent worker-side model execution.

The cluster must already be running. Developers do not start separate Spark masters or workers.

Submit shared-cluster integration tests from your checkout on `ecetesla1`:

```bash
env PYTHON_BIN="$PWD/.venv/bin/python" \
  ./scripts/submit_cluster.sh tests/integration/<job>.py
```

A cluster integration job must:

1. be small and deterministic;
2. exit with a non-zero status when an assertion fails;
3. print a short success marker when it passes;
4. use canonical records from `spark_llm_summarization.models`;
5. avoid writing intermediate handoff files;
6. clean up temporary state it creates;
7. use the shared cluster only for behavior that requires Spark/GPU execution.

See `scripts/cluster_smoke.py` for the submission pattern.

### 4. End-to-end pipeline validation

Run after the required component implementations have been merged.

Validate the complete path:

```text
Document
  -> TokenizedDocument
  -> Chunk
  -> ChunkSummary
  -> DocumentSummary
```

Use a small validation workload for correctness only. Do not use end-to-end validation results as performance measurements.

### 5. Measured experiment runs

Measured runs use versioned workload definitions and experiment configurations, require exclusive use of the shared cluster, and record the metadata defined in `docs/experiments.md`.

## Workflow for one implementation task

```text
Take issue
  -> branch from current main
  -> implement against the shared module interface
  -> add/update unit tests
  -> run local unit tests
  -> run host integration on ecetesla1 if a real external dependency is required
  -> run shared-cluster integration if Spark/GPU behavior must be tested
  -> open PR with the validation commands and results
  -> merge after required validation passes
```

After a dependency is merged, rebase the downstream branch onto `main` and use the merged implementation in production and integration code. Synthetic fixtures may remain in isolated unit tests.

Do not depend on another developer's temporary files or generated intermediate pipeline outputs.

## Validation by pipeline task

| Issue | Primary validation |
|---|---|
| #8 GovReport loader | Unit tests for row-to-`Document` mapping; host integration against the pinned dataset revision |
| #10 Qwen tokenizer | Unit tests for record/identity behavior; host integration against the pinned tokenizer revision |
| #11/#12 chunking | Local unit tests, including empty, boundary, and multi-chunk cases and token preservation |
| #13 equal-count partitioning | Local unit tests for determinism, count balance, valid partition IDs, and token-length independence |
| #14 token-balanced partitioning | Local unit tests for deterministic longest-first assignment and resulting partition loads |
| #17 Qwen inference | Unit tests for identity/configuration behavior; GPU/shared-cluster integration for real inference and worker reuse |
| #18 merge | Local unit tests with a fake summarizer; GPU integration with #17 for the real merge path |
| Full pipeline | Small shared-cluster end-to-end validation before measured experiments |

## Synthetic fixtures

Reusable synthetic records live in `tests/fixtures/records.py`.

They are test inputs only. They are not generated pipeline outputs and are not used as interfaces between implementation tasks.
