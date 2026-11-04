# Validate an NF4 comparison

NF4 is an optional weight-format comparison, separate from the agreed FP16 run
matrix. The [execution reference](../reference/execution.md#nf4-weight-format)
defines its loading controls and memory accounting. INT8 is not supported.

## Prepare the environment and local configurations

Use the [runtime guide](runtime.md) to install a matching host-local worker
environment on every reserved GPU host. Add the optional extra to its install:

```bash
worker_environment=/absolute/path/to/worker-venv
UV_PROJECT_ENVIRONMENT="$worker_environment" uv sync --frozen \
  --extra inference --extra quantization
```

The added packages are restricted to Linux x86_64. CPU preparation on the Mac
does not install or run bitsandbytes. Use the same source, lockfile and worker
environment for both treatments; install before any measured application starts.
The original pinned model assets are reused and quantized locally during loading.
Charge loading according to the
[complete-job timing boundary](../reference/measurements.md#timing-and-acceptance).

Copy your deployment configuration to ignored `configs/local-quantization.toml`.
Add these entries to its existing `[runtime.packages]` table, retaining the other
pins:

```toml
accelerate = "1.6.0"
bitsandbytes = "0.45.5"
```

Keep `model.weight_format="fp16"` and `model.precision="float16"` in this base.
Copy it to `configs/local-nf4.toml` and change only `model.weight_format` to
`"nf4"`. Both files must select the correct installed worker Python. Do not
change the base between format comparisons.

## Validate before freezing measurements

Run the existing per-host CUDA/model smoke and complete-document integration
checks with each configuration through the
[session preflights](run-experiments.md#validate-before-a-session) and
[integration checks](testing.md#host-integration-checks).
Inspect each replica's `inference` identity and
check output acceptance, token/call coverage, merging, memory and quality.
Two-worker checks support development but do not validate the principal pool.

Validate full source/output limits and the longest scalar merge on all three
GPUs, separately for FP16 and NF4:

```bash
.venv/bin/python scripts/submit_cluster.py --config configs/local-quantization.toml \
  scripts/check_batch_capacity.py --config configs/local-quantization.toml --widths 1 2 \
  --output /absolute/shared/path/to/study/readiness/fp16-capacity
.venv/bin/python scripts/submit_cluster.py --config configs/local-nf4.toml \
  scripts/check_batch_capacity.py --config configs/local-nf4.toml --widths 1 2 \
  --output /absolute/shared/path/to/study/readiness/nf4-capacity
```

Add width four only after reviewing width-two evidence; the existing diagnostic
supports `--widths 1 2 4`. Capacity probes force the output cap and do not estimate
natural-workload throughput. Use disjoint complete-job calibration documents to
choose feasible widths with memory headroom. Less weight memory does not remove
KV-cache growth, scalar-merge cost, padding or generation differences.

For the [short-input batch sweep](input-volume.md), the diagnostic also accepts
the ordered prefixes `1 2 4 6` and `1 2 4 6 8`. Validate each retained wider
prefix separately for each weight format. Legacy uniform-only proofs do not
establish padded capacity for these settings.

## Freeze, run and interpret the comparison

Use the [candidate template](../../configs/experiments/quantization.example.toml)
only for a separately declared comparison. Set its base configuration, manifests
and calibrated widths before freezing. It does not inherit FP16 controls from
an earlier campaign automatically.

```bash
.venv/bin/python scripts/run_experiments.py freeze \
  --spec configs/experiments/quantization.example.toml \
  --output /absolute/shared/path/to/study/quantization
.venv/bin/python scripts/run_experiments.py commands /absolute/shared/path/to/study/quantization
.venv/bin/python scripts/run_experiments.py run /absolute/shared/path/to/study/quantization
.venv/bin/python scripts/run_experiments.py report /absolute/shared/path/to/study/quantization
```

Follow the [campaign rules](../reference/execution.md#campaign-specifications)
for freezing and repetition matching. The `quantization_batching`
group requires one unchanged source manifest and partition assignment, fixed
inference controls and a common pinned environment. Reports separate:

- FP16 versus NF4 at each common batch width, isolating weight format.
- Width one versus each higher width within a format, isolating batching.

After calibration, the group can also include an additional NF4-only width four
condition. It contributes a within-NF4 batching contrast, without a substituted
FP16 width-four baseline. A separately selected operating point with different
widths changes both format and width; describe that joint treatment explicitly
and select it from calibration, rather than choosing a favorable measured run.

Reports retain actual chunk widths, stage work, generated tokens, memory,
ROUGE-L and output differences. Failed or missing
cells supply no numeric contrast; common-width pairs remain usable when an
extra wider cell fails. A changed processing graph invalidates the comparison.
Lower memory or fewer generated tokens alone is not a throughput/quality gain.

Use the [bundle procedure](result-bundles.md) for a standalone campaign, or
[collection](collect-results.md) for a registered study. Then follow the
[export procedure](result-exports.md). CSV controls identify weight format;
comparison tables/figures retain common-width and within-format effects.

## Local verification

```bash
.venv/bin/python -m unittest tests.unit.test_model_loading \
  tests.unit.test_quantization tests.unit.test_principal_campaigns -v
```

These checks cover CPU-only preparation and failure handling. They do not
establish working NF4 kernels, a feasible batch limit or a measured speedup.
