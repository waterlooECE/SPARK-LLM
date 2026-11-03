# Longer inputs versus wider batches

This supporting study compares two ways to increase nominal source tokens in a
model call. One uses a longer scalar input; the other processes several short
chunks together in a tensor batch. It uses the existing document-owned pipeline.
The separate [size-by-width study](chunk-size-batching.md) also tested long inputs
at width two; those conditions are outside this comparison.

| Nominal source tokens per full call | Scalar input | Short-chunk batch |
|---:|---|---|
| 2,048 | 1 × 2,048 | 1 × 2,048, shared baseline |
| 4,096 | 1 × 4,096 | 2 × 2,048 |
| 8,192 | 1 × 8,192 | 4 × 2,048 |
| 12,288 | 1 × 12,288 | 6 × 2,048 |
| 16,384 | 1 × 16,384 | 8 × 2,048 |

There are nine unique conditions. Three repetitions give 27 runs when all
conditions are feasible. Conditions are randomized together within each
repetition, with fresh controls. Historical runs retain their original meaning
and do not supply these new matched controls.

## Controls and interpretation

Use the same 48-report high manifest and partition membership, policy B,
three GPUs and twelve Spark partitions. Keep FP16, greedy decoding with natural
EOS, the 256-token output allowance and scalar merges. The two-report FIFO
window stays fixed across every condition. Synthetic capacity checks test full
widths; the real workload can underfill them. Retain actual width histograms,
padding and inactive generation slots instead of assuming the requested width
was always achieved.

The short-chunk sweep holds the processing graph fixed. Longer chunks change
chunk boundaries and merge work. Eight short requests also have eight output
allowances before merging, while one long request has one. Equal nominal input
tokens therefore do not imply equal computation, memory or summary quality.

The exporter reports each arm against the common scalar baseline and compares
the two shapes at equal nominal source-token totals. Speedup always divides
the named baseline's complete-job time by the candidate's time within the same
repetition. Report document and source-token throughput, generated work and
GPU memory alongside output coverage and ROUGE-1/2/L. Sampled GPU utilization
is a diagnostic; filling memory does not itself establish better throughput.

## Capacity, calibration and measured execution

Follow the [operating guide](reproducing-experiments.md) for connection,
deployment and local result collection. Use a separate study directory and the
[input-volume specification](../../configs/experiments/input-volume.example.toml).
The base configuration supplies the fixed admission and inference controls.

On the reserved, idle cluster, check 2,048-token batches with widths `1 2 4`,
then `1 2 4 6` and `1 2 4 6 8` in separate capacity invocations. Use the existing
`check_batch_capacity.py` procedure in the [capacity guide](calibration.md).
Every invocation forces the output cap, includes padded rows and checks the
longest scalar merge on all three GPUs. Retain each result locally. Failure
stops the invocation without lowering its width. A failed proof does not certify
earlier successful cases; retain a separate successful prefix proof.

Check larger scalar inputs at width one. Complete-document calibration uses
the disjoint calibration manifest and the same candidate conditions, with
`purpose="calibration"` and one repetition. Review actual batch filling and
quality before selecting conditions for measured execution. If a width is
infeasible, select a smaller declared comparison before freezing a new benchmark.
Never edit a frozen plan or use its failed timing as a completed observation.

After setting local paths, use the existing freeze/run commands. Declare quality
requirements beside the frozen campaign before launching it:

```bash
.venv/bin/python scripts/run_experiments.py freeze \
  --spec configs/experiments/input-volume.example.toml \
  --output results/studies/input-volume/benchmark
make input-volume-pairs CAMPAIGN_DIR=results/studies/input-volume/benchmark \
  OUTPUT=results/studies/input-volume/required-pairs.json
```

Copy the frozen `benchmark/` directory unchanged to the new server study root.
Configure `.env.input-volume` once with these local/remote study roots and
`STUDY_CAMPAIGNS="benchmark"`. Use the same SSH identity and existing driver
environment as in the operating guide, then run:

```bash
make preview-all ENV_FILE=.env.input-volume
make run-all ENV_FILE=.env.input-volume
```

The controller collects and verifies each result before proceeding. The full specification
declares 36 required output pairs, including planned partners without results.
Run offline quality scoring with that requirement file and use the existing
export and publication procedures. Missing partners cannot silently pass.

## Scalar inputs above 16,384 tokens

The existing capacity checker accepts larger scalar inputs without an inference
code change. Use `--chunk-source-tokens 18000 --widths 1` with the existing
cluster submission procedure. Check 20,000 and 24,000 in separate invocations,
each with a new output directory. Keep the prompts and 256-token output allowance
fixed. Each invocation also checks the longest scalar merge on every GPU.

When reproducing these checks, wait until other controllers finish and the
reserved pool is idle. Collect and verify each result before proceeding; stop at the first
failure. A configured context budget does not establish GPU capacity, and a
successful synthetic check does not establish natural-workload throughput.

These additional scalar lengths are outside the equal-token comparison above.
Keep its frozen plan unchanged. A separate measured length comparison needs
fresh baseline controls and declared output comparisons for the selected
feasible sizes. Larger source chunks can change generated work and final text.

## Sixteen short requests versus one 32,000-token request

The [32,000-token specification](../../configs/experiments/input-shape-32000.example.toml)
compares `chunk_source_tokens=2000, chunk_width=16` with
`chunk_source_tokens=32000, chunk_width=1`. A fresh 2,000-token width-one
control completes the existing input-volume comparison. Three conditions and
three repetitions give nine runs on the same 48-report high workload, with
policy B, three GPUs and twelve partitions.

Use the capacity ladder through sixteen at exactly 2,000 source tokens and a
separate scalar 32,000-token proof. Keep FP16, the two-report FIFO window and
the 256-token per-request output cap. Follow the freeze, required-pair and
sequential-controller procedure above with this specification. Its declaration
contains nine output pairs, including the direct matched shape comparison.

The [retained benchmark](../../evidence/input-shape-benchmark/README.md) completes
all nine runs. All nine output pairs pass structural checks but change text,
leaving preservation inconclusive. The
[findings](../findings.md#sixteen-short-requests-versus-one-long-request) report
the paired timings, changed work and actual batch filling. These observations
remain separate from the single-run calibration cohorts below.

Width sixteen is a maximum: natural tail chunks can be shorter and the fixed
admission window can underfill a batch. Report actual widths and generated work.
A full batch has sixteen prompt wrappers and output allowances; the scalar
request has one. Equal nominal source volume therefore does not establish equal
computation or equivalent summaries.

## Quantization follow-up

Use the [NF4 procedure](quantization.md) after establishing the FP16 capacity
and throughput frontier. Compare FP16 and NF4 at common widths first. Then
evaluate any additional feasible NF4 width as a separate operating point,
preserving the same source coverage and quality checks. More batch capacity
does not establish a throughput gain. The existing implementation quantizes
weights, while its KV cache remains unquantized.

## Retained calibration and offline review

The nine-condition [input-shape calibration](../../evidence/input-volume-calibration/README.md)
and four-condition [larger scalar calibration](../../evidence/large-scalar-calibration/README.md)
are complete. Each configuration has one timing on sixteen disjoint reports;
neither cohort supplies repeated benchmark estimates. All larger scalar capacity
checks pass on every GPU. The [findings](../findings.md) retain observed times
and inconclusive output-preservation decisions.

For the completed nine-run benchmark, initialize local paths once and use new
output directories. The frozen exporter and quality validator read an unchanged
local extraction; the maintained review selects the benchmark scope explicitly:

```bash
ANALYSIS=results/analysis/input-shape-copy
PURPOSE=benchmark
BUNDLE=results/experiments/input-shape-2000x16-study-20261102/bundles/benchmark-evaluation-complete.tar.gz
PAIRS=evidence/input-shape-benchmark/required-pairs.json
.venv/bin/python scripts/bundle_results.py extract "$BUNDLE" \
  --output "$ANALYSIS/evidence/$PURPOSE"
FROZEN="$ANALYSIS/evidence/$PURPOSE/source"
PYTHONPATH="$FROZEN/src" .venv/bin/python "$FROZEN/scripts/export_results.py" \
  --campaign "$ANALYSIS/evidence/$PURPOSE" --output "$ANALYSIS/$PURPOSE-export"
PYTHONPATH="$FROZEN/src" .venv/bin/python "$FROZEN/scripts/validate_summaries.py" \
  --campaign "$ANALYSIS/evidence/$PURPOSE" --output "$ANALYSIS/$PURPOSE-quality" \
  --requirements "$PAIRS"
.venv/bin/python scripts/analyze_input_volume.py \
  --analysis-root "$ANALYSIS" --output "$ANALYSIS/review" --purpose "$PURPOSE"
```

Quality validation exits 3 for an inconclusive preservation decision. Inspect
its report before continuing; a structural failure or missing pair must not be
ignored. For either calibration cohort, set `PURPOSE=calibration`, choose its
complete bundle and use `evidence/input-volume-calibration/required-pairs.json`
or `evidence/large-scalar-calibration/required-pairs.json`, respectively. Use a
different new `ANALYSIS` directory for each cohort. Omitting `--purpose` retains
the calibration default. Regenerating published charts only needs the compact
retained records: follow [the paper guide](../report/how-to.md).
