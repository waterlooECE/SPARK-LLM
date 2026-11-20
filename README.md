# Spark LLM summarization

This project measures document placement for distributed LLM summarization of
GovReport documents using Apache Spark and Qwen. It also compares GPU batching
and alternative execution settings. The [proposal](docs/proposal/proposal.md)
describes the research; [findings](docs/findings.md) describe the saved results.

## Start here

Follow the [experiment workflow](docs/guides/reproducing-experiments.md#experiment-workflow)
to run an experiment. For individual tasks, choose a procedure below.

| I want to… | Start with | What I need |
|---|---|---|
| Install and check the project | [Install and verify locally](docs/guides/install.md) | uv and access to install the pinned CPU dependencies |
| Run a preset as my own experiment | [Prepare a separate experiment](docs/guides/prepare-experiment.md) | A current preset, personal storage roots and installed server tools |
| Start, monitor or continue GPU work | [Run and monitor experiments](docs/guides/run-experiments.md) | A frozen instance, booked pool and the required preflight evidence |
| Copy and inspect a stopped study | [Collect and verify results](docs/guides/collect-results.md) | Its instance identifier, connection settings and storage space |
| Find the team's cloud results | [Find experiment results](docs/guides/find-results.md) | The experiment number and access to the shared results folder |
| Analyze my results | [Generate figures and tables](docs/guides/result-exports.md) | My verified campaign results and required comparisons |
| Regenerate the selected publication figures | [Rebuild figures from saved results](docs/guides/reproduce-results.md) | The compact measurements and inputs already in the checkout |
| Build the existing report | [Build the report](docs/report/how-to.md) | Local setup, checked publication assets and TeX tools |
| Update the talk | [Update the presentation](docs/presentation/README.md) | The saved PowerPoint and the selected evidence |
| Change the code | [Develop and test](docs/guides/development.md) | Local setup and the repository's code style |

## Documents and artifacts

| Purpose | Location |
|---|---|
| Find experiment and report issues | [Team task index](TASKS.md) |
| Match runs to experiments and find shared controls | [Experiment-to-run map](docs/experiment-runs.md), [run-name table](docs/experiment-runs.csv) |
| Select a comparison and its settings | [Experiment list](docs/experiments.md), [experiment matrix](docs/proposal/experiment-plan.md), [configuration roles](configs/README.md) |
| Look up commands and result paths | [Study CLI](docs/reference/study-cli.md), [execution reference](docs/reference/execution.md), [measurements](docs/reference/measurements.md) |
| Inspect results and their sources | [Findings](docs/findings.md), [saved evidence](evidence/README.md), [evidence map](docs/report/evidence-map.md) |
| Build the paper | [Paper source](docs/report/report.tex), [build guide](docs/report/how-to.md) |
| Edit the presentation | [PowerPoint](docs/presentation/presentation.pptx), [presentation guide](docs/presentation/README.md) |
| Understand the implementation | [Architecture](docs/architecture.md), [approach diagrams](docs/diagrams.md) |
| Package the project | [Packaging procedure](docs/guides/packaging.md) |

## Repository layout

| Directory | Purpose |
|---|---|
| `src/spark_llm_summarization/` | Reusable implementation |
| `scripts/` | Command-line entry points |
| `configs/` | Shared presets and scientific configurations |
| `tests/` | Automated checks and fixtures |
| `docs/` | Guides, research documents and publication sources |
| `evidence/` | Per-run measurements and compact publication inputs |
| `research/` | Sources and assessments supporting study decisions |
| `data/`, `results/`, `local/` | Ignored inputs, working outputs and personal files |

After successful builds on `main`, CI updates `docs/report/report.pdf` and keeps
the build artifact. See the [paper build guide](docs/report/how-to.md#build-the-paper).
Publication builds need no server connection.

The completed [Nebula 1.5B/7B comparison](evidence/nebula-model-comparison/README.md)
includes all 66 matched input-shape timings, memory and stopping measurements.
[Findings](docs/findings.md#matched-15b-and-7b-model-cohorts) explain the runtime
and batching differences and the limits on quality conclusions.
The [local trace analysis](evidence/nebula-trace-analysis/README.md) adds report
latency and generated work across source lengths, observed batch fill and
separate scalar-merge timings. [Reproduce it](docs/guides/analyze-nebula-traces.md)
from downloaded results without accessing the running pipelines.
