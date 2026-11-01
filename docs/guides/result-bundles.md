# Save and copy result bundles

Use `scripts/bundle_results.py` to preserve a stopped campaign or study directory.
A study directory can include several campaigns, calibration/capacity evidence
and analysis outputs. The tool uses the Python standard library and needs no GPU,
model weights or dataset download.

## Create the snapshot

Stop the Spark application and samplers before bundling. On the machine holding
the original results:

```bash
.venv/bin/python scripts/bundle_results.py create \
  --source /absolute/shared/path/to/study \
  --output /absolute/shared/path/to/bundles/study.tar.gz
```

Choose the result directory itself, keeping model and dataset caches outside it.
Every regular file is retained, including frozen source/lockfiles, input and
assignment manifests, all attempts, logs, raw traces, summaries, quality inputs
and saved analysis. External paths inside configurations or logs remain as
provenance; their referenced files are not copied automatically. Links within
the result tree and special files are rejected. Runner locks, Python bytecode and `__pycache__`
directories are omitted.

The output archive must be outside its source and both output names must be new.
The tool acquires existing campaign locks, reuses frozen-plan/input validation
and rejects detected source changes during creation. It does not query remote
processes, so stop writers first. Failed, excluded and unfinished attempts remain
in the snapshot; they do not become successful results.

Two files are published after the snapshot checks pass:

- `study.tar.gz`: relative result paths and an internal `bundle-manifest.json`
  recording every file's size and SHA-256, plus frozen campaign identities.
- `study.tar.gz.sha256`: the archive's SHA-256 as a plain hexadecimal digest.

The archive is a transport snapshot containing the raw files. Gzip compression
is lossless and does not remove traces or reduce measurements to averages.
Bundle verification checks integrity; campaign reports and quality checks still
determine scientific validity and completeness.

## Transfer and verify

Copy both files with the usual `scp` or `rsync` command. For example, on the local
machine, replacing the account, host and paths:

```bash
mkdir -p results/bundles
scp cluster-user@cluster-host:/absolute/shared/path/to/bundles/study.tar.gz \
  cluster-user@cluster-host:/absolute/shared/path/to/bundles/study.tar.gz.sha256 \
  results/bundles/
.venv/bin/python scripts/bundle_results.py verify results/bundles/study.tar.gz
.venv/bin/python scripts/bundle_results.py extract results/bundles/study.tar.gz \
  --output results/study-copy
.venv/bin/python scripts/bundle_results.py verify results/bundles/study.tar.gz \
  --directory results/study-copy
```

Verification checks the archive digest, exact member list, individual file sizes
and hashes. Extraction verifies into staging, validates frozen campaign inputs
and publishes to a new directory. It rejects duplicate names, path traversal,
links and unexpected or missing files. It never overwrites an existing result
directory. `--directory` also detects changed, missing or added files in an
extracted copy. These commands return nonzero on a failed check.

## Reproduce analysis

Use the pinned CPU data/evaluation environment from the README. Run each
campaign's saved implementation, selecting its package through `PYTHONPATH`.
For a study containing a `campaign` subdirectory:

```bash
PYTHONPATH=/absolute/path/to/study-copy/campaign/source/src \
  .venv/bin/python /absolute/path/to/study-copy/campaign/source/scripts/run_experiments.py \
  report /absolute/path/to/study-copy/campaign
```

Compare regenerated reports with the saved snapshot. Use the existing
[calibration](calibration.md) and [compute-cost](compute-cost.md) commands for
separate evidence reports. Keep the original archive and create a working copy
for new analyses or annotations. Changes to reports are detected by subsequent
directory verification; Python caches and lock files remain excluded.

## Version selected evidence

Keep selected complete snapshots as `.tar.gz` archives with their `.sha256`
files under `evidence/`. Keep the compact analysis records and publication
figures directly accessible. Expanded campaigns and temporary analysis copies
belong under ignored `results/`; do not track both representations.

The [evidence index](../../evidence/README.md) defines the retained checkpoints
and provides their reproduction commands. For a new checkpoint, copy the
original archive and checksum together, then verify before adding them to Git:

```bash
.venv/bin/python scripts/bundle_results.py verify evidence/NEW_CHECKPOINT/study.tar.gz
.venv/bin/python scripts/bundle_results.py extract evidence/NEW_CHECKPOINT/study.tar.gz \
  --output results/study-copy
```

Do not prune frozen source, logs or duplicated inputs from an existing archive.
Its exact file inventory is part of the saved provenance. These records support
validation; plotting selected report figures uses the checked analysis data.

Focused local checks:

```bash
.venv/bin/python -m unittest tests.unit.test_result_bundles -v
```
