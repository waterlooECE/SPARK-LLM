# Research and decision evidence

Research supports choosing an approach, replacing it, or deciding that a local
comparison is necessary. An existing implementation receives no preference in
the assessment of scientific suitability.

## Current investigations

| Question | Evidence and assessment | Proposed experiment | Short decision |
|---|---|---|---|
| Which extensions could strengthen the study and improve useful GPU throughput within the documented three-GPU budget? | [Ranked theoretical assessment](study-extensions/assessment.md), [source register](study-extensions/sources.md), [search record](study-extensions/search-log.md) | [Research questions and comparison methodology](study-extensions/methodology.md) | Prioritize bounded rolling admission, token-aware batching, and a continuous-batching comparison; these are research recommendations, with no compatibility assessment or execution. |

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

Large datasets, model weights, and generated project outputs belong in the
existing ignored evidence directories. This folder contains review notes,
small attributed numerical extracts, and links to primary sources. The first
review was conducted on 2026-10-31; it changes no inference implementation.
