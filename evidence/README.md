# Saved experiment evidence

This directory retains selected measurements and their supporting records.
Local working copies and installed environments remain under ignored `results/`.
Keep each named checkpoint unchanged; a different set of runs gets a new name.

For the folder structure of your own runs, see
[study and result storage](../docs/reference/execution.md#study-identifiers-and-result-storage).
It distinguishes working attempts, collected snapshots and analysis exports.
This repository directory holds the selected publication records; a study's
own `evidence/` is a link to its latest verified raw snapshot.

Use the [retention procedure](../docs/guides/result-exports.md#keep-the-results-used-by-a-publication)
when selecting records from a new study, and the
[raw-bundle storage rules](../docs/guides/result-bundles.md#store-the-evidence)
for original archives and backups. Existing archives listed here remain at
their documented paths; they have not been migrated to an external store.

| Checkpoint | Scope | Campaign ID |
|---|---|---|
| [Complete FP16 study](full-study/) | 84 runs across all principal and natural conditions | `fc9c2feb908d5e168fa8`, `d92d0913946d2312cb8e` |
| [Execution policy](execution-policy/) | Six matched document-owned/independent-chunk runs | `2cae44c5ac95a36f61c0` |
| [Experiment 5: execution policy on 1,000 reports](experiment-5/) | Proof-of-run logs, result tables and raw-bundle checksums for six accepted runs on the high 1,000-report workload | `0aa095636918156d9378` |
| [Workload size and reduced weak scaling](workload-scaling/) | 30 runs across ten scalar conditions, three repetitions | `146fc453b9c1518ee06b` |
| [Compute placement](estimated-compute/) | Nine fresh A/B/C runs on the original high workload | `227ec603ab2b17f4d49c` |
| [Chunk size and width-two batching](chunk-size-benchmark/) | 27 accepted runs, one OOM and two deferred; compact records with original receipts | `e5d3e6fdb0cab112e29d` |
| [Short-wide versus long-scalar input](input-shape-benchmark/) | Nine accepted runs, three repetitions per shape; all nine output comparisons structurally valid, preservation inconclusive | `a29b08707fe3b39580df` |
| [Nebula input shape](nebula-input-shape/) | 33 runs on 500 fixed reports and one GPU; eleven conditions, 45 changed-text comparisons | `2d503ecb2eccc4fdb76b` |
| [Larger natural workloads](af-natural/) | 54 accepted 1,000-report jobs, A/B at K=3/12/48; all 63 output comparisons structurally valid, preservation inconclusive | `f072c4787eaccd04933e` |
| [Length scaling](length-scaling/) | All 54 scalar runs, three repetitions per condition | `fc9c2feb908d5e168fa8` |

The [combined timing and rerun review](all-study-review/README.md) joins the earlier
120 accepted runs across 40 conditions without duplicating raw archives. It
retains every condition's three timings and records no mandatory reruns.

The nine benchmark cohorts contain 252 accepted runs, including the 54 larger
natural-workload jobs and 33 separate Nebula input-shape timings. Historical records
with 84, 120, 129 or 156 runs retain their earlier scopes; overlapping scalar
checkpoints add no observations. Calibration and synthetic capacity checks are
separate from this total.

The [larger-workload design records](workload-design/README.md) retain the
original source-pool verification and corpus characterization adopted for the
1,000-document studies. These are compact CPU metadata receipts, separate from
benchmark timings. Temporary review reports and their earlier candidate matrices
remain outside Git.

The separate [compute-cost calibration](compute-cost-calibration/README.md)
retains six calibration runs with a fixed fit/held-out split and a reproduced
cost-model screen. Those runs are not part of the benchmark count.

The [chunk-size capacity screen](chunk-size-capacity/README.md) retains synthetic
three-GPU uniform-batch checks at widths one and two for all five source sizes.
It includes the reused 2,048-token proof and four new larger-size probes.
These checks are separate from benchmark timings and natural-summary evaluation.

The [padded-batch capacity investigation](chunk-size-padding-capacity/README.md)
retains the subsequent benchmark OOM and five padding-aware checks. Padded
width-two checks pass through 12,288 tokens; the 16,384-token check fails.
The original uniform proofs remain unchanged and do not establish long padded
batch capacity.

The [complete-document chunk-size calibration](chunk-size-calibration/README.md)
retains ten successful runs on 16 disjoint reports. It checks actual batch
occupancy and source coverage at all five sizes. All 13 output comparisons pass
structural checks but change text, so output preservation remains inconclusive.

The [short-chunk batch capacity screen](short-chunk-batch-capacity/README.md)
validates padded 2,048-token FP16 batches through width eight on all three GPUs.
Its compact original proofs and memory records are separate from the earlier
size-by-width study and from natural-workload timing evidence.

The complete FP16 checkpoint contains both finished campaigns. The scalar
checkpoint retains the earlier analysis used by the report and figure checks.

The complete scalar checkpoint covers three workload profiles under equal-count
and source-token balanced placement, with one to three GPU workers. Each run
processes 48 reports using scalar FP16 inference. The original principal plan
includes further studies; a complete scalar stage does not complete that plan.
See the [findings](../docs/findings.md) for interpretation and the rerun review.

## Storage and reproduction

The checked CSV/JSON measurements are kept outside the archives so readers can
inspect individual runs and use them for tables. Selected figures stay alongside
their analysis or in `docs/report/figures/`.

Use [figure reproduction](../docs/guides/reproduce-results.md) for the selected
report graphs and the [report guide](../docs/report/how-to.md) for the PDF.
[`publication-inputs/`](publication-inputs/README.md) supplies the frozen workload
layouts and trace-derived diagnostics alongside the existing per-run CSV/JSON
records. It retains original configurations and timing receipts for all 129
accepted benchmark runs, including the workload-size retry's separate attempts.
No repetitions or inconclusive quality decisions are removed.
Use [report input preparation](../docs/report/how-to.md#evidence-and-reproduction)
to derive the intermediate report records from these retained diagnostics.

The separate [input-shape records](input-shape-benchmark/README.md) retain their
own original receipts and checked analysis. To reproduce their frozen export,
offline quality scoring and `--purpose benchmark` review from the complete raw
bundle, follow the [input-shape guide](../docs/guides/input-volume.md#retained-calibration-and-offline-review).

The `.tar.gz` files preserve the complete raw checkpoints. Each has an archive
SHA-256 companion and an internal manifest with per-file checksums. They include
traces and generated summaries, with the frozen configuration and source needed
to revalidate each run. Repeated source snapshots and selected corpus records
are part of that provenance, rather than additional plotting inputs. They do
not contain installed environments, model weights or full dataset caches.
Archive hashes in the compact manifest identify the original sources; routine
publication builds do not claim to have reread or revalidated those archives.

Keep the original archives unchanged. Extract working copies under ignored
`results/` only when validating raw evidence or rerunning the full offline
analysis below. Do not track the expanded copies. The scalar archive overlaps
the complete principal campaign but retains the earlier analysis inputs used by
the report's scalar diagnostics and their reproduction commands.

## Reproduce the complete study

The [complete checkpoint](full-study/) retains the 72-run principal campaign and
the 12-run natural campaign in separate raw archives. `study.json` joins the
validated results with worker diagnostics and quality comparisons. The ranked
`rerun-review.csv` covers every condition; `rerun-decision.json` records no
compulsory reruns or exclusions.

After `make setup`, restore into a new local workspace:

```bash
saved=evidence/full-study
workspace=results/full-study-reproduction

.venv/bin/python scripts/bundle_results.py extract \
  "$saved/principal.tar.gz" --output "$workspace/evidence/principal"
.venv/bin/python scripts/bundle_results.py extract \
  "$saved/natural.tar.gz" --output "$workspace/evidence/natural"

for campaign in principal natural; do
  PYTHONPATH="$saved/analysis-source/src" .venv/bin/python \
    "$saved/analysis-source/scripts/export_results.py" \
    --campaign "$workspace/evidence/$campaign" \
    --output "$workspace/$campaign-export"
done
```

Recalculate quality with the saved required comparisons:

```bash
PYTHONPATH="$saved/analysis-source/src" .venv/bin/python \
  "$saved/analysis-source/scripts/validate_summaries.py" \
  --campaign "$workspace/evidence/principal" --output "$workspace/principal-quality" \
  --requirements configs/quality/study-fp16-20261031/principal-all.json
PYTHONPATH="$saved/analysis-source/src" .venv/bin/python \
  "$saved/analysis-source/scripts/validate_summaries.py" \
  --campaign "$workspace/evidence/natural" --output "$workspace/natural-quality" \
  --requirements configs/quality/study-fp16-20261031/natural.json
```

Both quality commands return **exit code 3**, meaning inconclusive output
preservation. This is the recorded outcome: all 102 comparisons pass structural
checks, 75 preserve identical text and 27 change text. A successful timing run or
a small ROUGE difference does not change that decision. Do not suppress exit 3
as a quality pass or chain these commands with `&&`.

Use the retained offline analyzer to reproduce the joined diagnostics:

```bash
PYTHONPATH="$saved/analysis-source/src" .venv/bin/python \
  "$saved/analysis-source/scripts/analyze_study.py" \
  --analysis-root "$workspace"
```

`diagnostics/` contains full-precision run and review CSV files with a job-time
figure. Compare scientific output hashes with `full-study/analysis-provenance.json`.
The saved package and lockfile preserve the analysis implementation separately
from the frozen benchmark source. Source snapshots may differ from a newer
checkout; numerical results and figures should be compared in the same pinned
environment. The report consumes checked records derived from these outputs;
see [report reproduction](../docs/report/how-to.md).

The retained analysis package includes the later pool-receipt change in
`study.py` and the added `study_diagnostics.py`. Re-exporting from this package
therefore changes those source-snapshot entries in export provenance. Compare
the scientific files under `tables/` and `figures/`, together with `plot-data.json`.
The original exports and frozen campaign files remain unchanged.

`control.tar.gz` retains available pre-run probes and per-run transfer receipts.
`controller.tar.gz` retains the batch controller source and its completed log.
The [validation record](full-study/validation.json) summarizes the offline checks.
Only 53 scalar runs have individually linked probe records; the later controller
checked the pool but discarded its responses. This limits interference claims.
The development controller retains timestamped pool-check receipts for new runs.

## Reproduce the execution-policy comparison

The [execution-policy checkpoint](execution-policy/) retains the complete raw
campaign, its frozen source, the validated export and the three passing required
output comparisons. `control.tar.gz` preserves the six pre-run pool records and
collection receipts. `stage-diagnostics.json` records stage-specific native task
spans and worker completion intervals. These intervals are not GPU idle time.

Restore and revalidate into a new local workspace:

```bash
saved=evidence/execution-policy
workspace=results/execution-policy-reproduction
.venv/bin/python scripts/bundle_results.py extract \
  "$saved/campaign.tar.gz" --output "$workspace/campaign"
PYTHONPATH="$saved/export/source/src" .venv/bin/python \
  "$saved/export/source/scripts/export_results.py" \
  --campaign "$workspace/campaign" --output "$workspace/export"
PYTHONPATH="$saved/quality/source/src" .venv/bin/python \
  "$saved/quality/source/scripts/validate_summaries.py" \
  --campaign "$workspace/campaign" --output "$workspace/quality" \
  --requirements "$saved/quality-requirements.json"
.venv/bin/python "$saved/analysis-source/analyze.py" \
  --campaign "$workspace/campaign" --quality "$workspace/quality" \
  --output "$workspace/stage-diagnostics.json"
```

The quality command returns zero only after all three named pairs pass.
The report build checks the versioned export before deriving its timing table.
This campaign uses fresh document-owned controls and remains separate from the
84-run main study. The raw archive contains no installed environment or model
weights. See the [findings](../docs/findings.md#document-owned-versus-independent-chunks)
for the comparison's scope and limitations.

## Scalar analysis checkpoint

### Retained scalar files

The `study.tar.gz` archive retains raw outputs and traces, together with the
frozen campaign source and inputs. They contain no installed environment,
model weights or full dataset cache. The scalar archive also contains
controller receipts, available pre-run host probes and the selection record.

Full-precision CSV files record runs, paired effects and strong scaling.
The complete checkpoint adds worker/task diagnostics, condition variation,
`rerun-review.csv` and selected plots. `validation.json` records the audit;
`analysis-provenance.json` binds the diagnostic inputs, script and outputs.
The complete checkpoint's `analyze.py` reproduces its diagnostics. The report
uses [matching checked observations](../docs/report/data/length-scaling.json).

### Verify and reproduce the scalar analysis

Run from the repository root after `make setup`. These commands use local files
and do not start Spark or model inference. Every output directory must be new.

```bash
saved=evidence/length-scaling
workspace=results/length-scaling-reproduction

.venv/bin/python scripts/bundle_results.py verify "$saved/study.tar.gz"
.venv/bin/python scripts/bundle_results.py extract \
  "$saved/study.tar.gz" --output "$workspace/evidence"
.venv/bin/python scripts/bundle_results.py verify \
  "$saved/study.tar.gz" --directory "$workspace/evidence"

.venv/bin/python scripts/export_results.py \
  --campaign "$workspace/evidence/principal" --output "$workspace/export"
.venv/bin/python scripts/validate_summaries.py \
  --campaign "$workspace/evidence/principal" --output "$workspace/quality" \
  --requirements configs/quality/study-fp16-20261031/principal-length-scaling.json
.venv/bin/python "$saved/analyze.py" --root "$workspace"
```

Tables and standard charts are in `export/`; the scalar diagnostics are in
`diagnostics/`. Compare their CSV and plot hashes with `analysis-provenance.json`.
The required-pair quality check must assess and pass all 63 declared comparisons.
The exporter correctly reports the larger principal campaign as incomplete.
Analysis uses maintained offline tools; the runtime source used by the benchmark
remains frozen inside the archive. Byte-identical plots require the same pinned
analysis environment. See the [export guide](../docs/guides/result-exports.md).

## Submission

The course project deliverables specify a ZIP or tarball uploaded to the LEARN
group dropbox, with instructions for running the code and dataset locations.
They do not require a GitHub link. Input datasets and large outputs must be left
out of that submission. The instructions also require a code backup and prohibit
posting the code in a public repository. These evidence archives are retained for
the implementation repository, separately from the submission package.


## Reproduce workload size and reduced weak scaling

The [workload-size checkpoint](workload-scaling/README.md) retains all 30
accepted runs and the original quota-interrupted attempt. It includes the
15 passing required output comparisons, full-precision paired effects and
weak-scaling ratios. The frozen exporter and offline analyzer reproduce the
results from the raw archive. Follow its commands in a new local workspace;
no server access or inference is required. The selected report figures and
editable presentation read the checked analysis through
the [publication generator](../scripts/render_report_figures.py).


## Capacity and batching calibration

[`capacity-calibration/audit.json`](capacity-calibration/audit.json) retains the
original preflight audit used to select the measured chunk widths. Its checksum
is stored beside it. It covers widths one, two and four and scalar merge-capacity
checks on the calibration workload. The historical local paths inside the audit
identify its original receipts; they are not inputs to publication generation.
These checks do not supply extra benchmark repetitions or capacity guarantees
for other chunk sizes or weight formats.

The separate [input-shape calibration](input-volume-calibration/README.md) and
[larger scalar calibration](large-scalar-calibration/README.md) retain thirteen
single-run document observations. [Scalar capacity](large-scalar-capacity/README.md)
retains original three-GPU proofs through 24,000 source tokens. These compact
records supply supporting publication assets without adding benchmark repetitions.

## Matched Nebula model cohorts

[1.5B and 7B input shapes](nebula-model-comparison/README.md) retain 66 checked
timings and separate model baselines, complete structural comparisons,
driver-phase records and final-call stopping screens. The 7B campaign adds
33 observations to the existing inventory, bringing it to 318 across eleven
cohorts. Both quality-preservation verdicts remain inconclusive.

The [local trace analysis](nebula-trace-analysis/README.md) reuses those 66 runs
to describe source-length associations, report latency, batch fill and scalar-merge
generation time. It adds no benchmark observation. Its checked report medians,
length summaries and figures retain the original quality limits.
