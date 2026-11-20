# Analyze the saved Nebula traces locally

The [trace analysis](../../evidence/nebula-trace-analysis/README.md) extends the
completed 1.5B/7B comparison using the downloaded results. It reads all 66
accepted runs, verifies 198 raw trace files and reconstructs 33,000 report
timings. No server connection, model loading or inference is needed. Original
campaigns, configurations, accepted results and quality verdicts stay unchanged.

## Reproduce the analysis

Use the verified local copies recorded by the
[model comparison](compare-nebula-models.md). From the repository root:

```bash
small=results/experiments/nebula-input-shape-20261108T202128086231Z/snapshots/20261111T113943Z
large=results/experiments/nebula-input-shape-7b-20261108T202145290172Z/snapshots/20261116T152433Z

.venv/bin/python scripts/analyze_nebula_traces.py \
  --small-study "$small/runs" \
  --large-study "$large/runs" \
  --output results/nebula-trace-reproduction \
  --plots
```

The destination must be new and outside retained inputs. The default protocol
and completed comparison bind the model identities, frozen plans and saved
input checksums. Configuration and manifest controls must still match, and
each used result or trace must match its previously recorded checksum. Missing
events, unexpected retries, changed dependencies, inconsistent batch membership,
invalid clocks and counter mismatches stop the analysis. Used inputs are
checksum-verified again before export.

The November 17 operation is
`results/operations/nebula-trace-analysis-20261117T113000Z/`. Its
`analysis-design.json` records the exploratory grouping and interpretation
before trace extraction. The first exploratory export is preserved beside
`validated-analysis/`, which supplies the retained evidence. This is an
analysis of previously inspected aggregate results, not preregistration of an
unseen experiment.

## Measurement definitions

**Report elapsed time** is the interval from `document_started` to
`document_completed` on one worker's monotonic clock. The start, calls and
completion must belong to the same process and Spark task. Two reports can be
in flight, so their elapsed intervals overlap. Summing these latencies does not
reconstruct job runtime. Initialization, loading and report admission before
`document_started` are outside this interval.

**Paired report-latency ratio** is the same model, report and repetition's
2,048×1 elapsed time divided by the candidate elapsed time. Ratios are formed
before taking the median across the three repetitions. They are distinct from
the existing complete-job speedups. Cross-model timing repetitions are not
treated as matched pairs.

**Generated work** sums recorded generated tokens over every logical chunk and
merge call, including intermediate outputs. Final-summary generated length and
stopping flags are retained separately. **Touched GPU intervals** take the union
of a report's call intervals; another report may share those intervals. Neither
this quantity nor a latency residual measures physical GPU idle time.

**Physical batch width** counts members of each unique tensor batch. Its mean
weights each batch once; the full-batch percentage uses chunk batches as its
denominator. A report's **chunk-width exposure** instead averages the batch
width seen by each of its logical chunk calls. It can describe the experience
of a source-length group without assigning a shared batch's full duration to
multiple groups.

**Generation time** uses the recorded `model.generate` timer once per tensor
batch. Chunk and scalar-merge totals must match the accepted stage metrics.
They exclude initialization and orchestration and remain separate from job
wall time. **EOS-inactive slots** count positions after a member's logical
generation ended while its batch continued. Their denominator is generated
tokens plus inactive slots among chunk calls. Input padding uses padded input
slots as its denominator. Neither percentage is a measured hardware waste or
idle-time fraction.

## Source-length groups and repeated observations

All 500 reports are used. Sort by `(source_token_count, document_id)` and split
at `floor(500*i/3)` to obtain groups of 166, 167 and 167 reports. Their source
ranges are 1,079–6,168, 6,168–11,297 and 11,337–64,246 tokens. Equal lengths
can cross a boundary because IDs break ties. No output, runtime or stopping
flag affects membership.

Collapse the three timing repetitions per model, condition and report before
describing these groups. The 11,000 resulting report/condition observations
reuse 500 reports; they are not 11,000 independent source samples. Final stop
fractions average repeated flags rather than treating repeated outputs as
additional quality samples. Original output-preservation verdicts remain
inconclusive.

The source-length figure uses ten rank bins of 50 reports. Each point is the
median source length and median report measurement in its bin. Shaded bands
are nearest-rank report quartiles after collapsing timings, not confidence
intervals. The last bin contains the longest sources even though its plotted
x-coordinate is the bin median. No significance or equivalence test is supplied.

## Files and interpretation

| File | Contents |
|---|---|
| `report-timings.csv` | All 33,000 report timings, logical work, final stopping and batch exposure. Kept in the local operation. |
| `report-medians.csv` | 11,000 report/condition records after collapsing three timings and pairing report-latency ratios. |
| `batch-runs.csv` | Unique chunk/merge batch counts and timers, observed fill, padding and EOS-inactive slots for all 66 runs. |
| `batch-widths.csv` | Full observed chunk-batch width histogram for each run. |
| `length-strata.csv` | Source-only group counts, latency/work quartiles, call counts, batch exposure and final cap-hit fractions. |
| `length-bins.csv` | Ten-bin summaries used in the source-length figure. |
| `analysis.json` | Compact plot inputs, unchanged quality verdicts, interpretation and 974 used-input hashes. |
| `figures/trace-source-length.*` | Report latency and generated work by source length for both models at the three endpoint shapes. |
| `figures/trace-batching.*` | Requested versus observed chunk width and separate chunk/merge generation timers. |
| `plot-provenance.json` | Rendering-source, exact analysis-input and figure hashes. |

The observed batch-fill limit, growing scalar share and length-dependent
latency ratios describe the tested pipeline. They are consistent with
diminishing gains from wider chunk batches, but do not isolate a scheduling or
decoding cause. Long scalar input changes the number of calls, merges,
generated tokens and final outputs together. Its shorter job time is not a
fixed-work throughput or quality-preservation result. Source-grounded factuality
and coverage remain the separate [blinded review](review-nebula-quality.md).
