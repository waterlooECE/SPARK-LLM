# Spark LLM summarization

This project studies LLM summarization of unchanged GovReport documents with
Apache Spark and Qwen. It compares document-placement policies under native
Spark scheduling. GPU batching tests whether faster local inference changes
the benefit of balancing. Complete-job throughput is assessed alongside
summary quality.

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
- `results/`: ignored evidence and generated outputs.
- `local/`: ignored personal notes and archived working files.

## Documentation

- [Presentation](docs/spark-llm.pptx)
- [Experiments and expected mechanisms](docs/experiments.md)
- [Architecture](docs/architecture.md)
- [Cluster and booking](docs/cluster.md)
- [Report build and figure selection](docs/report/how-to.md)
- [Testing](docs/guides/testing.md)
- [Original proposal](docs/proposal/proposal.md) and [revised proposal](docs/proposal/proposalv10.md)

The report and proposal have separate LaTeX workflows. The reproduction guide
is the operating entry point.
