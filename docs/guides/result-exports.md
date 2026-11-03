# Reproducible tables and figures

Export a stopped, retained campaign after verifying its result bundle. The
exporter rebuilds campaign analysis and revalidates raw traces, metrics, summaries
and quality inputs. It does not trust a saved `reports/summary.json` or launch GPU
work. Original campaign files and frozen run source remain unchanged.

## Generate an export

From the repository root, install the pinned CPU plotting extra:

```bash
uv sync --frozen --extra data --extra evaluation --extra analysis
.venv/bin/python scripts/export_results.py \
  --campaign /absolute/path/to/copied-study/campaign \
  --output /absolute/path/to/new-analysis-export
```

The output must be a new directory outside the campaign. The exporter uses the
campaign lock, checks input hashes before and after analysis, and publishes only
after tables and figures finish. Do not run other writers against the evidence.
Missing/failed/excluded/invalid attempts remain visible. Only freshly validated
successful runs contribute numeric values. Export success does not mean the
campaign is complete or its hypotheses are supported.

## Read and use the artifacts

`tables/` contains CSV observations and summaries plus LaTeX fragments:

Condition and run tables identify the workload and its controls: `p`, `K` and
chunk width/size. They report accepted/planned repetitions with time, throughput,
work and ROUGE-L. Run rows retain the existing human-review status field for
compatibility; it is not an acceptance requirement. A separate attempt table
records failures, exclusions and controller status.

Worker and stage tables report memory and generated work. Phase, chunk-batch and
dependency tables add planning costs, physical batch occupancy and observed
delays. Chunk-batch counts exclude scalar merges. Nested phases and dependency
rows can overlap, so they cannot be summed into complete-job wall time. Stage
generation seconds are distinct from complete-job throughput.

`tables/work-aware.csv` puts each planned run's throughput beside its generated
work and actual chunk batch width. It also reports full batches, padding and
inactive EOS slots. Missing or invalid runs keep their state and have blank
performance values. `plot-data.json` retains these observations and condition
statistics; an unavailable denominator has no numeric observation.

`metric-definitions.json` defines the denominators. Generated tokens/s uses the
complete-job wall time and counts intermediate chunk and merge outputs. The
per-allocated-GPU rate divides that work by GPU count and complete-job time.
Chunk generation rates instead divide by summed generation intervals across
workers. These intervals can overlap across hosts, so their sum is not job
wall time. Generated-token throughput measures executed work, not summary quality.

Memory columns keep PyTorch allocated and reserved peaks separate from sampled
whole-device memory. Polling can miss a peak, and per-worker maxima need not occur
together. Worker completion tails describe when tasks finish; they do not measure
physical GPU idleness. Larger source chunks change the processing graph and
output allowance, so their timing ratios describe pipeline configuration tradeoffs.

Comparison tables use the matched A/B/C and strong/weak scaling reports, as well
as batching, partition-count and workload-size studies. Chunk-size and NF4
weight-format reports are also included. Each observation identifies its
repetition and contributing run IDs. A missing baseline leaves its comparison
without a denominator.

`tables/policy-pairs.csv` lists every planned same-K A/B repetition, including
unavailable partners and their states. Accepted pairs report `T_A - T_B` and
`ln(T_A / T_B)` alongside the existing ratio. Both are positive when B finishes
sooner. Each row identifies the workload manifest and K. Original driver start
timestamps give the A/B start gap; this gap includes the earlier job's execution
and is not idle time. An unavailable timestamp stays blank.

The comparison tables and `campaign-summary.json` summarize each workload/K
group separately, using medians and observed ranges. A completed A/B pair can
be reported while its cross-K partners are missing; the four-cell K contrast
still requires all its partners. A partial campaign remains incomplete. These
descriptive summaries make no confidence or efficacy-pass claim. Output-hash
differences remain separate from timing effects and do not establish quality
preservation.

When a campaign has a frozen analysis protocol, `analysis-plan.json` preserves
its exact bytes in the export. Its source path and checksum remain in provenance.

Declared [execution-policy comparisons](independent-chunks.md) add matched
document-owned/independent-chunk observations in
`tables/execution-policy-pairs.csv`, including stage and shuffle counters.

CSV keeps numeric precision. LaTeX rounds display values and escapes special
characters. Both condition and comparison tables label campaign purpose and
incompleteness. Missing numeric data is blank in CSV and `NA` in LaTeX, with n=0.
The [report build](../report/how-to.md) attaches complete benchmark exports by
label, checks their file hashes and snapshots tables/figures under relative
paths. It includes the conditions table; select additional figures and comparisons
when writing the results. Development and incomplete exports remain useful for
diagnostics but cannot be attached through the whole-campaign build option.
The report also uses separately audited scalar and complete-study records;
their scope and quality decisions are described in the report guide. This does not relax
whole-campaign export acceptance.

`figures/` contains standalone vector PDF and PNG versions of each plotted view:

- Complete-job time and useful throughput for each input manifest, with individual
  repetitions, medians, observed ranges and accepted/planned counts.
- A work-aware companion view of source throughput beside generated tokens,
  mean actual chunk width and padding. It preserves individual repetitions and
  unavailable conditions rather than assuming equal work or full batches.
- Length-variability curves only when matched selection metadata, fixed controls,
  source composition and token-volume tolerance identify an unambiguous family.
  Different source documents and generated work still limit causal interpretation.
- Matched contrasts with each policy's own baseline. Unavailable levels remain
  gaps; no chart is produced when a comparison has no matched observations.
- GPU generation timelines and terminal dependency delays for a representative
  run. Selection uses the run nearest the condition's median accepted job time,
  with ties resolved by repetition and then run ID. Intervals show conservative
  driver clock-alignment bounds; inconsistent mappings are omitted.

Native Spark task timestamps remain in `plot-data.json`. Per-call delays can
overlap and cannot be added into a job-time breakdown. A generation gap can
include initialization or another process's work, so it does not by itself
establish physical GPU idleness.

Calibration/development figures visibly say they are not benchmarks. Ranges are
min/max observations, not confidence intervals. Full raw values remain in CSV and
`plot-data.json`. No trend is inferred between untested levels. The figures use
fixed styles, bundled DejaVu fonts and deterministic jitter without TeX or a GUI.

`campaign-summary.json` retains freshly rebuilt analysis. `provenance.json`
records input/output hashes, environment, figure names and representative run
selection. The exported `source/` and lockfile preserve the analysis implementation,
which may be newer than the campaign's original run code. Existing campaign report
files and Python caches are excluded from the input hash inventory because the
exporter does not use them as evidence.

## Reproduce the same export

Keep both the original result bundle and the export. To rerun the saved exporter,
use its own pinned environment rather than the older run source:

```bash
cd /absolute/path/to/analysis-export/source
uv sync --frozen --extra data --extra evaluation --extra analysis
PYTHONPATH=src .venv/bin/python scripts/export_results.py \
  --campaign /absolute/path/to/another-verified-study-copy/campaign \
  --output /absolute/path/to/reproduced-analysis-export
```

Compare file hashes with the original export's `provenance.json`. Numerical tables
and plots are generated from saved observations; do not edit scientific values by
hand. Byte-identical image reproduction is checked in the same pinned environment;
different operating systems or binary library builds may render differently.
The [bundle tool](result-bundles.md) can also preserve an export directory.

## Verification

```bash
make test
```

Checks cover known effect/scaling values, signed effects, unavailable levels,
full-precision CSV, LaTeX escaping, stale/corrupted evidence, immutable inputs,
relocated-campaign reproduction and rendered artifacts. Rendering checks need
the analysis extra; the remaining unit suite can run without it.
