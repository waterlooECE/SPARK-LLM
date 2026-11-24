# Research and decision evidence

Research supports choosing an approach, replacing it, or deciding that a local
comparison is necessary. An existing implementation receives no preference in
the assessment of scientific suitability.

## Study decisions

| Question | Evidence and assessment | Proposed experiment | Short decision |
|---|---|---|---|
| Which workload size and controls address the original small-workload limits? | [Source-pool and corpus records](../evidence/workload-design/README.md) | [Larger-workload plan](../docs/proposal/experiment-plan.md) | Three fresh 1,000-document selections with matched A/B and K=3/12/48. Earlier candidate matrices are not an instruction to rerun every historical comparison. |
| Which extensions could strengthen the study within the three-GPU budget? | [Assessment](study-extensions/assessment.md) and [source register](study-extensions/sources.md) | [Comparison methodology](study-extensions/methodology.md) | The [proposal](../docs/proposal/proposal.md) selects bounded rolling admission with a separate ready-merge priority comparison, subject to a mechanism check. Continuous batching remains conditional. Token-aware reordering is an unselected candidate. |
| Which published experiments are closest to Nebula Experiment 9's GPU batching and input-shape measurements? | [Scope](experiment9-nebula/scope.md), [screening](experiment9-nebula/screening.md), [collection](experiment9-nebula/collection.md), [matrix](experiment9-nebula/experiment-matrix.md), [comparison](experiment9-nebula/comparison.md) and [conclusions](experiment9-nebula/conclusions.md), November 17, 2026 | Compare completed 1.5B/7B cohorts and saved traces; admit 14B after its complete verified collection. | Six bounded conclusions retain batching gains, the observed plateau, checkpoint differences and changed generated work. The contribution is a matched application-level characterization; cross-system performance superiority is not established. |

## Evidence standard

1. State the target workload, constraints, and selection criteria before ranking
   alternatives. Include the unmodified baseline among the candidates.
2. Seek primary papers and contrary findings. Use official documentation for
   compatibility and implementation behavior, not as independent proof of quality.
3. Record source version, location, evaluation conditions, and limits of transfer.
   Separate published measurements, project measurements, and hypotheses.
4. Preserve compact numerical extracts with units and provenance. Do not treat
   search snippets, product claims, or repeated citations as independent evidence.
5. Describe a research gap as bounded by the search performed. A missing result
   in this review is not proof that nobody has studied the question.
6. Prefer a narrow, fair experiment when published evidence does not resolve the
   decision. Predeclare quality requirements and the conditions for changing course.
7. Update the short decision when evidence changes. Keep dated reasoning and
   record superseded conclusions rather than rewriting experimental history.

This folder retains research cited by the proposal or needed to explain study
choices. The study-extensions review was conducted on 2026-10-31 and is focused
rather than systematic. Its source register records inspection depth and
transfer limits. The separate Experiment 9 scope is dated November 17, 2026;
paper selection, collection and detailed comparison are recorded separately from
that scope. The completed three-model comparison is integrated into the
[report](../docs/report/report.tex), [presentation](../docs/presentation/README.md)
and [findings](../docs/findings.md). The
[evidence map](../docs/report/evidence-map.md#experiment-9-related-work-interpretation-of-e26-and-e27)
records the retained source versions and measurement boundaries.
Search-session logs and exploratory reviews stay in ignored local storage.
Selected project measurements belong in [evidence](../evidence/README.md);
model weights and full dataset caches remain outside Git.
