# Apache Spark and LLM-Based Distributed Long-Document Summarization

This project studies document-length heterogeneity and load balancing in Spark-based distributed LLM summarization.

## Project Structure

- [`docs/proposal/proposal.md`](docs/proposal/proposal.md) — project proposal and experimental design
- [`docs/proposal/feasibility-check/`](docs/proposal/feasibility-check/) — feasibility-pilot results and supporting evidence
- [`docs/presentation/`](docs/presentation/) — presentation materials
- [`src/`](src/) — implementation
- [`scripts/`](scripts/) — experiment and utility scripts
- [`notebooks/`](notebooks/) — exploratory analysis
- [`tests/`](tests/) — tests
- [`features.md`](features.md) — implementation requirements and experiment features
- [`overview.md`](overview.md) — project overview
- [`requirements/`](requirements/) — assignment and project requirements

## Current Status

Feasibility pilot completed. Pipeline implementation is the next phase.

## Proposal PDF

GitHub Actions compiles `docs/proposal/proposal.tex` whenever proposal LaTeX or bibliography files are
pushed or changed in a pull request. After a push, the workflow commits the generated
`docs/proposal/proposal.pdf` back to the same branch so it is visible in the repository. The PDF is
also available from the workflow run's `proposal-pdf` artifact for 30 days. The workflow can be
started manually from the repository's **Actions** tab; manual and pull-request runs compile and
upload the artifact without committing it.
