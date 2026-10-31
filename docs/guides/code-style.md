# Code style and readability

These conventions apply to application code, scripts, tests and configuration.
Readability is part of completing every code change. Authors and coding agents
must apply these rules without waiting for a separate readability request.

## Logical blocks and blank lines

Write a function as a sequence of readable steps. Use **one blank line between
logical blocks**, including transitions between:

- reading inputs and validating them;
- independent checks of different invariants;
- validation and the main operation;
- preparing data, running inference and processing outputs;
- a completed loop and the calculation that consumes its results;
- producing results and writing or returning them.

Keep closely related statements together. Loading a path and its corresponding
record can form one block. An accumulator and the loop that fills it can also
form one block. Do not add a blank line after every statement, split an `if`
from its body, or separate a `try` from its `except` or `finally` clauses.

There is no required number of lines per block. Group statements by their
purpose. If a function is hard to scan, first make its steps visible with
spacing and clear names. Extract a helper when it represents a coherent
operation or removes meaningful repetition.

## Python layout

- Use four spaces for indentation and one statement per line. Avoid semicolons
  and single-line compound statements.
- Target 88 columns for code. Wrap long expressions using parentheses and
  readable indentation. Keep literal text intact when splitting it would obscure
  its meaning or change its value.
- Use two blank lines between top-level functions/classes and one between
  methods. Use one blank line between logical blocks inside a function.
- Group imports as standard library, third-party packages and project imports,
  with a blank line between groups. Keep imports explicit. Local imports are
  appropriate for optional dependencies and executor-only code.
- Expand comprehensions, chained expressions and conditional expressions into
  ordinary statements when understanding them requires tracing several steps.

`make lint` runs the pinned [Ruff](https://docs.astral.sh/ruff/configuration/)
checks for unused bindings, undefined names and basic statement layout.
CI runs the same checks. Simple assigned lambdas remain
allowed. The lint dependency group is separate from the inference environment.

Ruff's formatter is available for edited files, but a repository-wide format check
is not enforced. Formatter output alone does not establish readability: logical
grouping requires review.

## Names, functions and control flow

- Use `snake_case` for functions and variables, `PascalCase` for classes, and
  `UPPER_SNAKE_CASE` for constants.
- Prefer names that explain the domain: `partition_count`, `source_tokens` and
  `accepted_runs`. Short names such as `p`, `K` or `row` are appropriate in a
  small, clear mathematical or iteration context.
- Include units in timing and size names, such as `elapsed_seconds`,
  `started_monotonic_ns` and `peak_reserved_bytes`.
- Keep each function's purpose clear. Separate orchestration from reusable
  transformations and validation where that makes the flow easier to follow.
- Prefer guard clauses over deeply nested success paths. Give independent
  guards visual separation. Name complicated conditions or validation steps.
- Use lambdas for simple local keys or callbacks. Use named functions for
  substantial processing, validation or I/O.
- Keep error messages specific enough to identify the failed invariant and,
  where useful, the document, partition, configuration or artifact involved.

## Comments, interfaces and tests

Use docstrings to explain a public operation's contract, inputs/outputs and
important constraints. Comments should explain a reason, invariant, timing
boundary or surprising choice. Do not narrate obvious statements or use comments
as a substitute for readable structure.

Use type annotations for new or substantially changed public interfaces where
they clarify the contract. Reuse existing record types. Introduce an abstraction
when it has a concrete benefit; do not add one solely to satisfy a style rule.

Tests should visibly separate setup, action and assertions with blank lines.
Use descriptive test names, small relevant fixtures and assertions about useful
behavior. Formatting-only edits do not require new behavior tests.

Keep configuration controls grouped into named sections. In shell scripts, use
blank lines between argument handling, validation, execution and cleanup; quote
path arguments and keep error handling explicit.

Development tasks belong only in root `TODO.md`. Do not add TODO/FIXME comments
or pending-work lists to source files or release documentation.

## Applying the guide

For every code edit, review the entire function or logical unit you touched for
spacing, names and control flow. Correct nearby readability problems as part of
the work, while keeping unrelated formatting changes out of the patch.

Keep formatting-only edits distinguishable from behavior changes. Preserve
existing uncommitted work, literal values, scientific controls, token handling,
measurement boundaries and error behavior. Run appropriate existing checks for
behavior changes; for whitespace-only edits, verify that the executable
structure is unchanged.

Frozen campaign source, configurations, manifests and results retain their
original bytes. Even whitespace changes affect source hashes. Apply style
changes to development source without rewriting retained experiment evidence or
deploying to a running pipeline.

Repository-wide instructions in [AGENTS.md](../../AGENTS.md) require coding agents
to follow this guide. See the [development workflow](development.md) for package
boundaries and the [testing guide](testing.md) for verification commands.
