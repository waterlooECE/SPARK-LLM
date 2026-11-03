# Spark LLM summarization

This project measures how document placement affects LLM summarization of
unchanged GovReport documents using Apache Spark and Qwen. A separate comparison
tests how GPU tensor batching changes the relative performance of the placement
policies. The evaluation measures complete-job throughput and summary quality.

## Run and reproduce

Start with the [connection and reproduction guide](docs/guides/reproducing-experiments.md).
It covers the server workflow through result collection, followed by local
analysis and report builds.

```bash
make init
```

Edit the ignored `.env` once with your server and study locations. Then use the
same Make commands from the repository root:

```bash
make setup
make test
make status
```

`make help` lists the available commands. Server jobs use the retained campaign
source and configurations; local analysis uses verified result snapshots.

## Repository layout

- `src/spark_llm_summarization/`: reusable implementation grouped by responsibility.
- `scripts/`: command-line entry points.
- `configs/`: shared scientific controls and experiment specifications.
- `tests/`: automated checks and fixtures.
- `docs/`: project documentation and presentation materials.
- `data/`: ignored corpus inputs and prepared manifests.
- `evidence/`: compressed raw checkpoints and checked analysis data.
- `results/`: ignored working copies and generated outputs.
- `local/`: ignored personal notes and archived working files.
- `research/`: cited sources and assessments that explain study decisions.

## Documentation

- [Paper source](docs/report/report.tex)
- [Presentation](docs/presentation/presentation.pptx)
- [Saved experiment evidence](evidence/README.md)
- [Study findings](docs/findings.md)
- [Experiments and expected mechanisms](docs/experiments.md)
- [Architecture](docs/architecture.md)
- [Approach diagrams](docs/diagrams.md)
- [Research evidence](research/README.md)
- [Cluster and booking](docs/cluster.md)
- [Report build and figure selection](docs/report/how-to.md)
- [Testing](docs/guides/testing.md)
- [Project packaging](docs/guides/packaging.md)
- [Proposal](docs/proposal/proposal.md)

The report has a LaTeX build workflow. The reproduction guide is the operating
entry point.
