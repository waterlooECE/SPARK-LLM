# Repository instructions

## Code style

Read and follow [the code style guide](docs/guides/code-style.md) before editing
code, scripts, tests or configuration.

Readability is an acceptance criterion for every code change. Improve it in the
logical unit being edited without waiting for a separate request. In particular:

- Separate logical blocks and independent validation checks with a blank line.
- Keep related statements together; avoid both dense statement walls and a
  blank line after every statement.
- Use clear names, straightforward control flow and small coherent operations.
- Review the complete function or logical unit touched before finishing.
- Keep unrelated formatting changes out of the patch and preserve behavior
  during readability-only edits.

## Documentation style

Use familiar vocabulary while keeping necessary technical terms and the
sentence structure needed to explain them. Preserve the meaning of claims,
experimental controls, qualifications and measured results.

State observations and hypotheses neutrally. Avoid language that suggests a
preferred result or presents an unmeasured benefit as established. Use lists
for procedures or information readers need to compare; do not force prose into
repeated groups of three. Keep each paragraph on one subject, remove repeated
assurances, and use ordinary punctuation instead of decorative long dashes.
Do not replace precise terminology with a less accurate everyday synonym or
shorten sentences merely to meet a length target. Historical references and
quoted source material retain their original wording.

## Scope and experiment preservation

Inspect the working tree before editing and preserve existing staged,
uncommitted and user-owned changes.

Keep reusable implementation under `src/spark_llm_summarization/`, command-line
entry points under `scripts/`, and verification under `tests/`. Follow the
[development workflow](docs/guides/development.md).

Keep all remaining development tasks in root `TODO.md`. Do not scatter backlogs
through other documentation or add TODO/FIXME comments to source files.

Never reformat or rewrite retained campaign source, configurations, manifests or
results. Source bytes are part of experiment provenance. A local style or
documentation task does not authorize server access, deployment, GPU work,
remote Git operations, or interference with experiments.

## Verification

Run checks appropriate to the change and report their scope. Local unit tests
do not establish real GPU or distributed execution. For documentation-only
changes, validate links and whitespace; no pipeline run is required.
