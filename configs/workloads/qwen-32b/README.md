# Fixed-source inputs for Qwen2.5-32B-Instruct

These manifests retain the ordered 500 natural evaluation reports and the
disjoint 24 calibration reports used by the smaller-model comparison. The
pinned 32B tokenizer recounts every selected source and verifies its content
and reference hashes. `preparation.json` binds the parent files, generated
manifests and request budgets. This is CPU preparation evidence.

## Reproduce the inputs

From the repository root after [local setup](../../../docs/guides/install.md):

```bash
PYTHONPATH=src .venv/bin/python scripts/prepare_model_workloads.py \
  --model 32b --verify --download
```

`--download` permits dataset and tokenizer assets, without model weights.
Omit it when the cache is populated. Use `--cache-dir PATH` for another cache.
To write a separate copy, replace `--verify` with `--output PATH`, naming a new
directory. Existing manifests are never overwritten.

## Freeze the calibration screen

The [32B recipe](../../experiments/nebula/qwen-32b-calibration.json) declares
three single-timing pilots on the 24 calibration reports: 2,048×1, 2,048×15
and 30,720×1. It uses FP16, natural EOS, a 1,024-token output cap and a
31,687-token merge-source ceiling. The 500-report manifest reserves the matched
evaluation selection; it is not the calibration workload.

```bash
.venv/bin/python scripts/check_output_budget.py prepare \
  --recipe configs/experiments/nebula/qwen-32b-calibration.json \
  --output results/experiments/nebula-32b-screen-01
```

The output directory must be new. Preparation makes no server connection and
does not establish GPU admission. The queued runner records capacity checks,
pilots and their quality screens separately from benchmark measurements.
