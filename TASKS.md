# Team task index

Use the [Task list](https://github.com/users/ZifanSi/projects/2/views/5) to browse
issues or the [Team board](https://github.com/users/ZifanSi/projects/2/views/4) to
track progress. Assignments and status are maintained in GitHub.

## Team-authored paper and presentation

Use the [LaTeX writing outline](docs/report/report-human.tex) and the
[PowerPoint writing outline](docs/presentation/presentation-human.pptx).
The deck starts with the original cover, followed by headings for the problem
and contribution, system design, experimental methodology, Experiments 1–9,
and conclusions. Each experiment has three slides for its design, results, and
related work. Each working slide shows its owner or unassigned status and links
to the relevant issue. Authors can add slides to their sections as needed.

The [existing report](docs/report/report.tex) and
[existing deck](docs/presentation/presentation.pptx) are reference templates.
Use the [evidence map](docs/report/evidence-map.md) to check figures and claims.
Run `make report-human` for a local PDF preview. See the
[build guide](docs/report/how-to.md#build-the-team-authored-paper) for
prerequisites and the PDF published on `main`.

## Experiments

The experiment tasks cover analysis of the saved results, the report sections,
and preparing and presenting the corresponding slides. Runs are handled as a
common step. Once the results are available, these tasks can proceed
independently and in parallel.
Descriptions are in the [experiment list](docs/experiments.md).

For Studies 1–8, open `results/` in the [Google Drive project folder](https://drive.google.com/drive/folders/1xZs7jxTpTjHfzB8Cs7va9jDOSG0MH63H?usp=sharing).
Use the [results guide](docs/guides/find-results.md) to find each study's archives and
understand their contents. The [experiment-to-run map](docs/experiment-runs.md)
identifies the runs for each experiment.
The [run-name table](docs/experiment-runs.csv) lists the measurements to analyse.

| Experiment group | Task |
|---|---|
| Study 1: variability and strong scaling | [#74](https://github.com/waterlooECE/SPARK-LLM/issues/74) |
| Studies 2–3: batching and partition count | [#75](https://github.com/waterlooECE/SPARK-LLM/issues/75) |
| Study 4: natural workloads and AF01 batching | [#76](https://github.com/waterlooECE/SPARK-LLM/issues/76) |
| Studies 5 and 8: execution policy and compute placement | [#77](https://github.com/waterlooECE/SPARK-LLM/issues/77) |
| Studies 6–7: workload size and weak scaling | [#78](https://github.com/waterlooECE/SPARK-LLM/issues/78) |
| Study 9: input shape and batching | [#79](https://github.com/waterlooECE/SPARK-LLM/issues/79) |

Each experiment owner contributes the papers most relevant to their assigned
studies and explains the connection in the shared Background and Related Work
section. Use the same sources on the corresponding related-work slides.

Every report author adds the sources they cite to the
[shared bibliography](docs/report/references.bib) and reuses existing entries
when available.

## Shared report sections

The report writers also lead or contribute to the corresponding shared slides.

| Shared section | Task | Presentation role |
|---|---|---|
| Abstract | [#88](https://github.com/waterlooECE/SPARK-LLM/issues/88) | |
| Introduction | [#80](https://github.com/waterlooECE/SPARK-LLM/issues/80) | Lead **Problem and contribution**. |
| System design and implementation | [#82](https://github.com/waterlooECE/SPARK-LLM/issues/82) | Lead **System design and implementation**. |
| Shared experimental methodology | [#89](https://github.com/waterlooECE/SPARK-LLM/issues/89) | Lead **Experimental methodology**. |
| Discussion and future work | [#83](https://github.com/waterlooECE/SPARK-LLM/issues/83) | Contribute synthesis to **Conclusions**. |
| Limitations | [#86](https://github.com/waterlooECE/SPARK-LLM/issues/86) | Contribute qualifications to **Conclusions**. |
| Reproducibility text | [#90](https://github.com/waterlooECE/SPARK-LLM/issues/90) | |
| Conclusion | [#87](https://github.com/waterlooECE/SPARK-LLM/issues/87) | Lead **Conclusions**. |
