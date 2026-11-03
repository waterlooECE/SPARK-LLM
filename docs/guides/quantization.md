# NF4 weight-format and batching experiment

NF4 is an optional supporting study after the FP16 principal comparison. The
backend, configuration, campaign comparison and exports are implemented. Local
checks exercise loading options and validation with test doubles; real CUDA
inference, memory capacity and quality still need validation on the cluster.
INT8 is not implemented.

## Fixed inference controls

`model.weight_format` selects `fp16` or `nf4`. `model.precision="float16"`
continues to specify computation and unquantized-module precision. Older frozen
configurations without a weight-format field retain their FP16 meaning.
NF4 uses bitsandbytes 0.45.5 with Accelerate 1.6.0, four-bit normal-float weights,
FP16 computation, packed UINT8 storage and no nested/double quantization.
Unconverted layers remain FP16. The model is loaded onto the single Spark-assigned
CUDA GPU; CPU/disk offload and model parallelism are rejected.

Prompt/token handling, greedy decoding, output cap, source coverage, tensor
batch formation and scalar merges use the existing inference path. The KV cache
remains unquantized. Identity records distinguish observed parameter storage,
converted-layer count, computation dtype and the cache dtype policy; they do not
claim a separate measurement of cache tensors. The model footprint field is
Transformers' parameter/buffer accounting. Actual capacity decisions use retained
allocator and sampled device-memory peaks, including the longest merge.

The loader checks converted NF4 layers and physical parameter/buffer placement.
Worker allocation, capacity-proof validation and offline metric rebuilding also
require the corresponding identity evidence. Worker reuse cannot cross weight
formats. Policy C remains FP16-only; this study uses one fixed A or B policy.

These loading controls follow the pinned
[Transformers bitsandbytes API](https://huggingface.co/docs/transformers/v4.51.3/en/quantization/bitsandbytes)
and [bitsandbytes release](https://github.com/bitsandbytes-foundation/bitsandbytes/tree/0.45.5).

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
That loading cost remains inside complete-job time and its initialization span.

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
checks with each configuration, following the runtime and
[testing](testing.md) guides. Inspect each replica's `inference` identity and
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

The [candidate template](../../configs/experiments/quantization.example.toml)
selects one high-variability manifest, token-balanced placement, three GPUs,
`K=12`, source chunk size 2,048 and widths one/two for both formats. Its four
conditions and three randomized repetitions add 12 supporting runs outside the
principal budget. Replace candidate settings with calibrated choices before
freezing. Existing campaigns do not automatically supply its FP16 controls.

```bash
.venv/bin/python scripts/run_experiments.py freeze \
  --spec configs/experiments/quantization.example.toml \
  --output /absolute/shared/path/to/study/quantization
.venv/bin/python scripts/run_experiments.py commands /absolute/shared/path/to/study/quantization
.venv/bin/python scripts/run_experiments.py run /absolute/shared/path/to/study/quantization
.venv/bin/python scripts/run_experiments.py report /absolute/shared/path/to/study/quantization
```

Freeze and command inspection use no GPU. The runner randomizes conditions within
each repetition; comparisons match by repetition. The `quantization_batching`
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

Use the shared [bundle](result-bundles.md), [export](result-exports.md) and
[report](../report/how-to.md) tools. CSV controls identify weight format;
comparison tables/figures retain common-width and within-format effects.

## Local verification

```bash
.venv/bin/python -m unittest tests.unit.test_model_loading \
  tests.unit.test_quantization tests.unit.test_principal_campaigns -v
```

These checks cover CPU-only preparation and failure handling. They do not
establish working NF4 kernels, a feasible batch limit or a measured speedup.
