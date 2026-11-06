# Run the input-shape comparison

For Study 9 on Nebula, use the
[separate preset and queue procedure](reproducing-experiments.md#run-study-9-on-nebula).
Its one-GPU controls are in the
[Nebula specification](../../configs/experiments/nebula/README.md).

## Matched 2,048-token ladder

Select `nebula-input-shape` in the
[experiment preparation](reproducing-experiments.md#run-study-9-on-nebula)
procedure. Keep the exact source manifest and settings supplied by the preset.
The matched rows and shared baseline are in the
[experiment plan](../proposal/experiment-plan.md#input-shape-configuration-matrix).
Admission checks cover the declared padded shapes and actual input preparation.
Do not change a frozen condition to make a failed diagnostic pass.

## Analyze the collected results

Complete [collection](collect-results.md) and generate the campaign's
[analysis export and output checks](result-exports.md#generate-an-export-from-collected-results).
The specialist reviewer is a separate local CPU command. It requires the complete
run and comparison counts in the
[input-shape matrix](../proposal/experiment-plan.md#input-shape-configuration-matrix)
to pass structural validation. Changed text can still leave output preservation
inconclusive.

Use `--benchmark-scope nebula-ladder` for Study 9. It checks the 500-report
ladder at K=12, with 33 runs and 45 output pairs. Supply that campaign's own
exports and quality assessment.

For each planned run, both the performance export and quality assessment must
use the final successful, nonexcluded attempt. The reviewer checks those
selections against the raw records. Earlier
failed, interrupted or excluded attempts remain in the history; an earlier
unfinished attempt may also remain after an explicit successful retry. Every
retry needs its original request and complete attempt history. Repeating an
apparently successful attempt also needs the recorded revalidation failure.
Retries remain outside their original randomized position and are disclosed
separately; they do not add repetitions or replace valid slow timings.

1. Select the exact campaign copy used by the export. Set `campaign` to that
   directory and `analysis` to the output printed by `study analyze`:

   ```bash
   campaign=/absolute/path/to/verified-study/evidence/input-shape
   analysis=/absolute/path/to/printed-analysis-output
   ```

   For a controller's working copy, the campaign may be directly under the study
   directory instead of its `evidence/` snapshot. Use the selected source from
   analysis rather than combining files from different copies.

2. From the local repository root, run:

   ```bash
   PYTHONPATH=src .venv/bin/python scripts/analyze_input_volume.py \
     --campaign "$campaign" \
     --export "$analysis/input-shape-export" \
     --quality "$analysis/input-shape-quality" \
     --purpose benchmark --benchmark-scope nebula-ladder \
     --output results/input-shape-review
   ```

   Choose a new output directory each time. Supply `--campaign`, `--export` and
   `--quality` together. The reviewer verifies that the export and quality
   assessment used the same unchanged campaign inputs; no directory renaming
   or copied layout is needed.

3. Inspect `analysis.json`, `runs.csv` and `provenance.json` in the review output.
   Check the declared observations and output comparisons, then read the retained
   acceptance decision. Keep actual widths, padding and generated work with the
   timing contrasts. Requested batch width is a maximum, and equal nominal
   source-token totals do not imply equal computation or summary quality.
   `analysis.json` retains all attempts and retry disclosures; `runs.csv` names
   each selected result directory and its attempt count.

The [measurement reference](../reference/measurements.md) defines throughput and
memory fields. Use the [figure procedure](result-exports.md) for publication
assets; completing this review does not select its results for the paper or deck.
The older `--analysis-root` form remains available for retained recipes. For
`--purpose benchmark`, it expects `evidence/benchmark/`, `benchmark-export/` and
`benchmark-quality/` below that root. Calibration uses the corresponding
`calibration` names. The default `--benchmark-scope retained` checks the
historical design below.

## Sixteen short requests versus one 32,000-token request

The historical `2000x16` benchmark used exactly 2,000-token chunks at widths one
and sixteen, and 32,000-token scalar chunks on 48 reports. Preserve those values
when reproducing it:

```bash
./scripts/study reproduce 2000x16
```

Its [records](../../evidence/input-shape-benchmark/README.md) and
[findings](../findings.md#sixteen-short-requests-versus-one-long-request) retain
its measurements and output-preservation decisions. They are not measurements
of the new exact-2,048 ladder.

## Retained calibration and offline review

The [input-shape calibration](../../evidence/input-volume-calibration/README.md)
and [larger scalar calibration](../../evidence/large-scalar-calibration/README.md)
have their own saved inputs and reproduction commands. Keep calibration,
synthetic capacity and repeated benchmark evidence separate.

For optional wider batches or NF4, follow the declared extension controls in the
[plan](../proposal/experiment-plan.md) and the [NF4 procedure](quantization.md).
Do not append these conditions to an existing frozen campaign.
