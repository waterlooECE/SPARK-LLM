# Saved experiment evidence

This directory retains selected checkpoints in the implementation repository.
Local working copies and installed environments remain under ignored `results/`.
Keep each named checkpoint unchanged; a different set of runs gets a new name.

| Checkpoint | Scope | Campaign ID |
|---|---|---|
| [Length scaling, repetition 1](length-scaling-r1/) | 18 accepted runs, one observation per condition | `fc9c2feb908d5e168fa8` |

The checkpoint covers three workload profiles under equal-count and source-token
balanced placement, with one to three GPU workers. Each run processes 48 reports
with scalar FP16 inference. The original campaign plan is retained and remains
incomplete; this checkpoint does not represent the whole study.

## Retained files

| File | Purpose |
|---|---|
| `study.tar.gz` and its `.sha256` | Verified raw evidence, including frozen source and the selected report text |
| `runs.csv` | Full-precision measurements for each accepted run |
| `paired-comparisons.csv` | Matched placement and scaling comparisons |
| `validation.json` | Recorded audit of the 18 runs |
| `analysis-provenance.json` | Original analysis environment metadata and input/output hashes |

The archive contains intermediate summaries and execution traces needed to
recheck the results. It contains no installed environment, model weights or full
dataset cache. The audit records the original per-attempt transfer receipts;
their extracted run evidence is retained in the combined archive.

The [report data](../docs/report/data/length-scaling-r1.json) records matching
SHA-256 values for the archive, run measurements and audit. It also identifies
the retained analysis provenance.

## Verify and restore

Run these commands from the repository root after `make setup`. They use only
local files and do not start Spark or model inference.

```bash
saved=evidence/length-scaling-r1
restored=results/length-scaling-r1

.venv/bin/python scripts/bundle_results.py verify "$saved/study.tar.gz"
.venv/bin/python scripts/bundle_results.py extract \
  "$saved/study.tar.gz" --output "$restored"
.venv/bin/python scripts/bundle_results.py verify \
  "$saved/study.tar.gz" --directory "$restored"
```

The extraction destination must be new. Verification checks the archive and each
retained file against their checksums.

## Rebuild charts

After restoring, use the implementation saved with the campaign:

```bash
PYTHONPATH="$restored/principal/source/src" .venv/bin/python \
  "$restored/principal/source/scripts/export_results.py" \
  --campaign "$restored/principal" \
  --output results/length-scaling-r1-charts
```

The output directory must be new. Tables are under `tables/`, figures under
`figures/`. The export revalidates raw evidence and labels the campaign as
incomplete. Its output hashes can be compared with `analysis-provenance.json`.
Byte-identical figure rendering requires the same pinned analysis environment.
See the [export guide](../docs/guides/result-exports.md) for details.

## Submission

The course project deliverables specify a ZIP or tarball uploaded to the LEARN
group dropbox, with instructions for running the code and dataset locations.
They do not require a GitHub link. Input datasets and large outputs must be left
out of that submission. The instructions also require a code backup and prohibit
posting the code in a public repository. This evidence archive is retained for
the implementation repository, separately from the submission package.
