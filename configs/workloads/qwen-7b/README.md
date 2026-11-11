# Fixed-source inputs for Qwen2.5-7B-Instruct

These manifests retain the ordered 500 reports from
[the natural subset](../reduced-500/natural-500.json) and the disjoint 24-report
[calibration selection](../af/calibration-source-guard.json). Source IDs and
content hashes stay unchanged. Token counts are recomputed with the pinned 7B
tokenizer; the original manifests retain their bytes.

`preparation.json` binds the parent files and generated manifests by checksum.
It records the tokenizer identity and request budgets for each candidate chunk
size. This is CPU preparation evidence; GPU capacity requires separate admission.

## Recount the inputs

From the repository root after [local setup](../../../docs/guides/install.md):

```bash
PYTHONPATH=src .venv/bin/python scripts/prepare_model_workloads.py --model 7b \
  --output results/workloads/qwen-7b-check --download
```

`--download` permits the pinned GovReport files and tokenizer assets in the
ignored `data/huggingface` cache. No model weights are downloaded. Omit it when
the cache is already populated. Use `--cache-dir PATH` for another local cache.
The output directory must be new. Replay a generated copy by adding `--verify`
with that output path. The saved preparation receipt binds its original
configuration bytes; current output-budget settings produce a separate receipt.

The command verifies raw-file checksums and every selected source/reference
hash, preserves report order and recounts source tokens. It rejects missing or
duplicate selected documents and calibration/evaluation overlap. Prompt and
merge budgets use the same formatter as inference.

Use the [7B preset procedure](../../../docs/guides/reproducing-experiments.md#optional-7b-follow-up)
to freeze a separate campaign from these inputs.
