# Data preparation and workload manifests

This block runs on CPUs. Install the pinned data extra without Torch/CUDA:

```bash
uv sync --frozen --extra data
.venv/bin/python -m unittest discover -s tests/unit -v
```

The adapter implements the [pinned GovReport loader's](https://huggingface.co/datasets/launch/gov_report/blob/32feeaede49fed993aef070bc4da09263fd0429a/gov_report.py)
`plain_text` conversion:
GAO Letter sections are omitted while their children are retained; CRS Letters
are retained; GAO recommendation highlights are omitted from references. The
adapter resolves the raw JSONL files at the configured commit, rather than the
upstream script's mutable `main` URLs. Documents are not rewritten after this
canonical conversion. IDs retain their `GAO_`/`CRS_` prefixes.

## Prepare and select

The first command permits dataset and tokenizer downloads during preparation.
The training raw files occupy approximately 1.1 GB. No model weights are needed.

```bash
.venv/bin/python scripts/prepare_data.py index \
  --output data/processed/corpus-index.json --download
.venv/bin/python scripts/prepare_data.py select \
  --index data/processed/corpus-index.json \
  --output data/processed/workloads-development
```

Indexing preserves complete source-token lengths with no special tokens or
truncation. It saves dataset/tokenizer identities and versions, raw-file
checksums, document/reference hashes, provenance, and length statistics. It
streams the reports and retains metadata, not full token arrays or source text.
Omit `--download` to require cached assets. Source files use the standard Hub
cache unless `dataset.cache_dir` is set; tokenizer assets use `cache.model_dir`.

Selection creates `calibration.json`, `low.json`, `moderate.json`, and `high.json`.
Defaults are **development candidates**: eight calibration reports, 48 reports
per evaluation workload, CV targets 0.1/0.5/1.0, and at most 2% pairwise source-token
volume difference. These values are explicit calibration inputs, not frozen
experimental choices. Change them with `--documents`, `--calibration-documents`,
`--target-cvs`, `--mean-source-tokens`, `--token-tolerance`, and `--seed`.

GAO/CRS quotas are identical across evaluation workloads and default to the
eligible corpus proportions; override with `--gao-documents`. Selection chooses
unchanged reports near target length distributions and repairs token totals by
swapping whole reports within the same source. It rejects infeasible matching
or non-increasing variability. Achieved CVs are recorded, not assumed equal to
targets. Duplicate source text is deduplicated before selection; empty sources
are excluded with counts. Calibration and evaluation are disjoint by source
content. Evaluation strata may share reports.

Every manifest retains ordered IDs, source/token counts, document/reference
hashes, selection controls, corpus-index checksum and statistics. Both policies
must consume the same manifest. Outputs are never overwritten; change the
destination for a new candidate. Freeze the chosen manifests after complete-job
calibration and before performance comparisons. The
[document workflow](document-workflow.md) derives chunk counts and fixed merge
graphs from these source lengths before inference.

## Select the natural evaluation subset

Use the same corpus index and the existing disjoint calibration manifest:

```bash
.venv/bin/python scripts/prepare_data.py natural \
  --index data/processed/corpus-index.json \
  --calibration data/processed/workloads-development/calibration.json \
  --documents 48 --seed 42 \
  --output data/processed/workloads-development/natural.json
```

This command samples whole reports uniformly without replacement from the
nonempty, deduplicated corpus after excluding calibration source content.
Calibration aliases with different IDs are also excluded. It imposes no length
targets, length caps, token-volume matching or GAO/CRS quotas. Long reports remain
eligible. Sampled source composition and length statistics are observed values;
a small sample need not reproduce the full corpus distribution exactly.

The `natural` manifest retains ordered original records, the seed, eligible pool
size, exclusion counts and calibration-content hashes. It also saves checksums
of the input index and calibration file. Selection requires matching provenance
and calibration records in that index, and needs no tokenizer, downloads or GPU.
Repeating the same inputs and seed produces the same output. Use a new output
file for a different candidate.

Choose the document count using complete-job calibration, then freeze it before
measured comparisons. Reuse this exact manifest across policies, worker counts
and batch treatments. It may share reports with the matched length strata;
the proposal does not treat it as independent evidence for all strata. The
length-matched `sizes` selector accepts only low/moderate/high references.

## Verify and replay

With the pinned assets already cached:

```bash
.venv/bin/python scripts/prepare_data.py verify --manifests \
  data/processed/workloads-development/calibration.json \
  data/processed/workloads-development/low.json \
  data/processed/workloads-development/moderate.json \
  data/processed/workloads-development/high.json \
  data/processed/workloads-development/natural.json
```

Verification rereads the pinned raw files, validates checksums, recomputes
selected document/reference hashes and token counts, checks membership and
statistics, and restores manifest order. Missing, duplicated or changed inputs
fail. The shared `verify_workloads` helper returns the original `Document`
records for later pipeline stages.

The host integration check compares every report byte-for-byte with the pinned
upstream mapping and checks lossless/repeatable Qwen tokenization beyond the
model's context size:

```bash
.venv/bin/python tests/integration/check_data_preparation.py \
  --output output/data-preparation-check.json
```

For a small local check, add `--fixture-dir tests/fixtures/govreport --download`.
This fetches only the reference script and tokenizer assets. Integration output
must be a new file; no GPU is required.

For Spark/GPU validation on two configured workers, use
`./scripts/submit_cluster.sh --config configs/local-two-gpu.toml`.
The primary three-GPU configuration remains in `configs/default.toml`.
