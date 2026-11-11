# Score saved summaries with LongDocFACTScore

This optional local pilot checks whether LongDocFACTScore can score our saved
GovReport outputs and exposes failures and truncation. It reads completed local
copies and writes separate evaluation files. It does not submit experiments,
read `.env`, connect to servers, or change benchmark acceptance decisions.

The published [LongDocFACTScore implementation](https://github.com/jbshp/LongDocFACTScore)
retrieves source sentence contexts using sentence embeddings, applies BARTScore
to the three candidates for each summary sentence, and averages the best scores.
The pinned package is version 1.0.0. Its defaults use
`sentence-transformers/bert-base-nli-mean-tokens` and `facebook/bart-large`.
The adapter preserves those methods and records the exact model revisions.

Scores average length-normalized log-likelihoods: higher, less negative values
indicate greater estimated consistency. They are not probabilities,
percentages of correct facts, or supported/contradicted labels. A short summary
that omits important findings can receive a favorable score. This pilot sets
no factuality acceptance threshold and does not change the ROUGE or output
preservation rules.

The [published evaluation](https://aclanthology.org/2024.lrec-main.941/) includes
scientific-document summaries. This GovReport pilot does not establish evaluator
accuracy on government reports or a transferable quality threshold.

## 1. Create an isolated environment

From the repository root, use Python 3.12 and the dedicated hashed dependency lock:

```bash
uv --cache-dir local/longdocfactscore/uv-cache venv \
  --python .venv/bin/python local/longdocfactscore/.venv
uv --cache-dir local/longdocfactscore/uv-cache pip sync \
  --python local/longdocfactscore/.venv/bin/python \
  configs/evaluation/longdocfactscore/requirements.txt --require-hashes
```

The benchmark `.venv`, root `pyproject.toml` and root `uv.lock` remain separate.
The lock was resolved for the local macOS ARM64 CPU pilot. Resolve and test an
equivalent isolated environment before using another platform.

## 2. Freeze a small sample of saved inputs

Select the local campaign directory containing `plan.json` and accepted attempts.
Use complete downloaded copies; this command rejects a local running status or
runner lock. It requires exactly one accepted attempt per selected run and
validates source, reference and final-output hashes.

This example uses the three reports from existing source-checked cases under
the baseline, width fifteen and longest scalar condition. These are targeted
feasibility examples, not a representative factual-error sample:

```bash
.venv/bin/python scripts/longdoc_factscore.py prepare \
  --campaign results/experiments/nebula-input-shape-20261106T133859625738Z/evidence/input-shape \
  --output results/longdoc-factscore-pilot/prepared \
  --run-id r001-s2048-b1 \
  --run-id r001-s2048-b15 \
  --run-id r001-s30720-b1 \
  --document-id GAO_GAO-16-239 \
  --document-id CRS_RL33551 \
  --document-id CRS_RL34491
```

`inputs.json` preserves the selection, original file hashes, exact saved source
text and summaries. The reference summary is hash-checked but is not the scoring
target; the generated summary is scored against the original report.
The same document IDs are required in every run, with matching source/reference
content. Omit all `--document-id` arguments to select a fixed-seed random sample
using `--sample-count` (default three) and `--seed` (default 852504).

Both preparation and scoring require new output directories outside the original
campaign. Existing evaluation outputs are not overwritten.

## 3. Download the evaluation assets once

```bash
local/longdocfactscore/.venv/bin/python scripts/longdoc_factscore.py download-models \
  --assets local/longdocfactscore/assets
```

This is the only evaluator command that uses the network. It downloads public
weights, model configuration and sentence-tokenizer data, about 2 GB, into the
separate local cache. It sends no reports or summaries. Model revisions and the
tokenizer archive checksum are pinned in
[`longdoc_assets.py`](../../src/spark_llm_summarization/measurement/longdoc_assets.py).
`assets.json` inventories the downloaded bytes. Scoring verifies that inventory
and loads only local assets, with Hub access disabled and CPU execution forced.

## 4. Score offline

```bash
local/longdocfactscore/.venv/bin/python scripts/longdoc_factscore.py score \
  --inputs results/longdoc-factscore-pilot/prepared/inputs.json \
  --assets local/longdocfactscore/assets \
  --output results/longdoc-factscore-pilot/scored \
  --threads 2
```

The evaluator uses its own BART and embedding models; it does not generate new
Qwen summaries. Identical source/summary hashes share one evaluation within this
invocation. Every original run/document membership remains in the report.
Repeated timing runs therefore do not create independent factuality samples.

## 5. Inspect coverage, failures and truncation

- `report.json` records requested pairs, unique outputs, scored and failed
  outputs, truncated outputs, condition means, package/model identities and
  all original memberships. An incomplete condition has no mean score.
- `scores.jsonl` preserves each completed unique evaluation or failure as it
  finishes. Each successful record includes per-sentence candidate scores,
  retrieved source contexts, source sentence offsets and token-limit checks.
- `request.json` binds the evaluation to the prepared input file's checksum.
- `backend.json` preserves model and implementation identities before scoring,
  including when an evaluation is interrupted.

The upstream embedding model can truncate individual sentences. BARTScore also
limits each retrieved context and target to 1,024 tokens. The adapter records
both types of truncation without changing the published scoring method. All
source sentences enter retrieval, but a score is not proof that every source
token was examined or every claim verified. Inspect the retained contexts,
especially when a relevant passage was not retrieved.

The published BARTScore wrapper can exit with code zero after a runtime error.
The pilot records this as a failed evaluation and returns a nonzero command
status for incomplete scoring. Model-loading failures also produce an incomplete
report. An interrupted evaluation leaves partial JSONL records; the absence of a
completed report is not a successful pilot. Rerun into a new scoring directory.

Use the [existing source-checked examples](../../evidence/nebula-input-shape/quality-review/README.md#verified-examples)
to inspect whether scores and retrieved passages distinguish known defects.
Those examples include omissions and incomplete endings, which are different
from factual contradictions. Agreement on these selected cases does not
establish whole-workload evaluator accuracy or justify a threshold chosen after
seeing the scores.

## Matched 1,024-token automated pilot

The [retained automated subset](../../evidence/nebula-quality-metric-1024/README.md)
selects a fixed-seed random sample of 24 reports from the completed 500-report
1.5B cohort. Baseline, width-fifteen and longest-scalar outputs give 72
memberships and 63 unique source/summary combinations. All score successfully;
nine reports per setting have evaluator-side source-embedding truncation. No
summary embedding, BART context or BART target is truncated. All observations
remain included.

The original automated report, per-membership scores and backend record retain
input hashes, complete coverage, score reuse, truncation and pinned model
revisions. The [publication adapter](../../src/spark_llm_summarization/publication/nebula_quality.py)
recomputes condition means and paired report-level changes using the saved
automated scoring records.

The paper and presentation use the same checked table. They report descriptive
scores with no calibrated GovReport threshold, human-validated factuality labels
or equivalence claim. Only 1,024-token outputs are scored, so this pilot cannot
establish improvement over 256 tokens. The frozen benchmark decision remains
inconclusive.
