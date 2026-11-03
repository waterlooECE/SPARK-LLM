# Compact publication inputs

These inputs support the maintained report and presentation without opening raw
archives. Full-precision per-run measurements and quality comparisons remain in
the other named evidence checkpoints. This directory supplies the frozen inputs
and diagnostics that previously required archive access.

`members.json` retains selected original archive members as UTF-8 text with their
original SHA-256 hashes. It includes campaign plans and workload assignments,
with per-attempt configurations, acceptance records and timing receipts. All 129
accepted benchmark runs are covered. The failed workload-size attempt remains
separate from its accepted retry. Historical paths inside these original records
are provenance, not setup instructions.

`diagnostics.json` contains stopping and batch-membership counts for all 84 main
study runs, with native task intervals for the six high-variability scalar runs.
These are derived records. Their original source archives and member locations
remain attached to the observations.

`manifest.json` records payload hashes, original archive identities and the
preparation source hashes. Preparation verifies the six source bundles and every
contained file. Routine builds check the compact payloads and retained analysis;
they do not revalidate the raw traces or recalculate quality scores.

See the [report guide](../../docs/report/how-to.md) for chart generation and the
explicit raw preparation command. The original archives remain necessary for
independent measurement validation, summary rescoring and frozen-source recovery.
