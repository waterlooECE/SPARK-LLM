# Spark LLM summarization

This project measures document placement for distributed LLM summarization of
GovReport documents using Apache Spark and Qwen. It also compares GPU batching
and alternative execution settings. The [proposal](docs/proposal/proposal.md)
describes the research; [findings](docs/findings.md) describe the saved results.

## Start here

Run from the repository root:

```bash
make setup
./scripts/study studies
```

Follow the [reproduction guide](docs/guides/reproducing-experiments.md) to connect,
prepare an experiment and collect its results. It also covers saved-result
reproduction and publication builds. Server work uses one ignored `.env` for
personal settings; shared experiment presets live in
[configs/studies.toml](configs/studies.toml).

For local development checks:

```bash
make lint
make test
make check-publication
```

## Documents and artifacts

| Purpose | Location |
|---|---|
| Run experiments and reproduce results | [Reproduction guide](docs/guides/reproducing-experiments.md) |
| Select a comparison and its settings | [Experiment list](docs/experiments.md), [configuration matrices](docs/proposal/experiment-plan.md) |
| Inspect results and their sources | [Findings](docs/findings.md), [saved evidence](evidence/README.md), [evidence map](docs/report/evidence-map.md) |
| Build the paper | [Paper source](docs/report/report.tex), [build guide](docs/report/how-to.md) |
| Edit the presentation | [PowerPoint](docs/presentation/presentation.pptx), [presentation guide](docs/presentation/README.md) |
| Understand the implementation | [Architecture](docs/architecture.md), [approach diagrams](docs/diagrams.md) |
| Develop and submit | [Development guide](docs/guides/development.md), [testing](docs/guides/testing.md), [packaging](docs/guides/packaging.md) |

## Repository layout

| Directory | Purpose |
|---|---|
| `src/spark_llm_summarization/` | Reusable implementation |
| `scripts/` | Command-line entry points |
| `configs/` | Shared presets and scientific configurations |
| `tests/` | Automated checks and fixtures |
| `docs/` | Guides, research documents and publication sources |
| `evidence/` | Saved measurements and publication inputs |
| `research/` | Sources and assessments supporting study decisions |
| `data/`, `results/`, `local/` | Ignored inputs, working outputs and personal files |

PDF builds run after pushes to `main`. See the [paper build guide](docs/report/how-to.md#build-the-paper)
for the CI artifact. Publication builds need no server connection.
