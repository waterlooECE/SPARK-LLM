# Data preparation and workload manifests

Complete [local installation](install.md) before these CPU commands. Run from the
repository root on the machine where you are preparing the dataset/tokenizer
cache, normally the server driver for fresh measurements. No Torch/CUDA or model
weights are needed for these steps.

For agreed studies, use the exact tracked manifests in the
[experiment plan](../proposal/experiment-plan.md). Do not regenerate them with
selector defaults. The [source-record contract](../reference/execution.md#source-records)
describes canonical conversion and identity checks.

For an additional experiment with a different document count or configuration,
use the [step-by-step example](prepare-experiment.md#change-a-configuration-before-preparing)
to connect workload selection to a new specification and prepared instance.

## Prepare and select

### Cache inputs for a prepared study

On the server driver, select `run_config`, `frozen_source` and `driver_python`
using the [runtime procedure](runtime.md#select-frozen-inputs). Populate the
dataset/tokenizer caches named by that configuration:

```bash
"$driver_python" "$frozen_source/scripts/prepare_data.py" index \
  --config "$run_config" \
  --output /absolute/shared/path/to/new-corpus-index.json --download
```

For `af` and the `large-*` presets, keep the supplied workload manifests.
The selector examples below create development candidates; they are not steps
for running those presets. Continue with the
[actual-manifest preflight](experiment-runner.md#cpu-preparation-preflight).

### Create development candidates

The first command permits dataset and tokenizer downloads during preparation.
The training raw files occupy approximately 1.1 GB.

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
Defaults create separate development candidates: eight calibration reports, 48 reports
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

### Fresh natural workloads

The retained [AF manifests](../../configs/workloads/af/) use separate sampling
and source-order seeds. Before preparing their campaign, replay them against the
pinned corpus index:

```bash
.venv/bin/python scripts/replay_source_selection.py \
  --index data/processed/corpus-index.json \
  --output results/source-selection/af-replay.json
```

The command reads the three retained AF manifests by default. `--manifests`
accepts other saved selections. The output must be a new file; source manifests
and historical records are never rewritten.

Replay keeps the first document ID for each nonempty source text, then excludes
24 calibration and 285 previously benchmarked sources. Those exclusions are
recovered from checked original workload records across the seven benchmark
cohorts and the separate calibration inputs, rather than trusted from the AF
manifests alone. Corpus-index identity, dataset/tokenizer metadata and every
selected record must agree. Standard manifest validation also rejects declared
benchmark leakage and malformed fresh-selection controls before execution.

Each draw samples without replacement from the sorted eligible IDs, then uses
its separate source-order seed to shuffle the selected records. Replay verifies
exact membership, order and statistics. The receipt preserves overlap counts and input checksums; inspect it against the
[retained source-pool records](../../evidence/workload-design/README.md).
Timing repetitions do not create additional source selections.

This check uses indexed metadata without loading a tokenizer, raw report text
or a model. It does not replace the raw-content check below or authorize the
proposed campaign. The [experiment plan](../proposal/experiment-plan.md) defines
the other execution requirements.

### Raw source replay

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

For Spark/GPU validation, use the selected frozen condition and follow
[runtime validation](runtime.md#validate-hosts-and-the-existing-cluster).
The direct launcher supports a selected one/two-GPU condition as well as the
three-GPU study configuration.
