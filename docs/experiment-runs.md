# Experiments and shared runs

For actual cloud folders, archive names and their contents, start with
[Find experiment results in the cloud](guides/find-results.md).

Use this table to find the measurements for an experiment. The
[run-name table](experiment-runs.csv) has one row per physical run, with every
experiment that uses it. Shared measurements have several experiment numbers
in the same row; they are not additional repetitions.

Runs are handled as a common step. Once the results are uploaded, experiment
tasks can analyse their mapped results independently and in parallel. A run can
support several studies without belonging to another teammate's task.

This is a planning map checked against local files on 6 November 2026. It does
not report live progress or certify completed measurements. AF's run IDs come
from its retained frozen plan. Shared-programme and Nebula run names are planned
names; their campaign IDs and execution order come from the selected frozen
instance, not this table.

## Which campaign supplies each experiment?

The shared programme keeps Studies 1–8 on Ecetesla, with AF in its existing
1,000-report campaign. Study 9 runs on Nebula with its own baseline.

Study 9's separate [Nebula specification](../configs/experiments/nebula/input-shape.toml)
and [workflow](../configs/experiments/nebula/README.md) define its one-GPU scope.

`A` is equal-count placement and `B` is token-balanced placement. In run names,
`p` is GPU count, `k` is Spark partition count, `b` is chunk batch width, and `s`
is the source-token limit. Each condition has three timing repetitions.

| Study | Task | Campaign and workload | Condition names used in the run-name table | Runs referenced | Shared measurements |
|---|---|---|---|---:|---|
| 1. Variability and strong scaling | [#74](https://github.com/waterlooECE/SPARK-LLM/issues/74) | Shared, 500 reports per profile | `principal-{low,moderate,high}-{a,b}-p{1,2,3}-b1` | 54 | Low/high three-GPU controls also serve other studies below. |
| 2. Placement and batching | [#75](https://github.com/waterlooECE/SPARK-LLM/issues/75) | Shared, 500 low/high reports | `principal-{low,high}-{a,b}-p3-b{1,4}` | 24 | The same width-one runs support Studies 1 and 2. |
| 3. Partition-count control | [#75](https://github.com/waterlooECE/SPARK-LLM/issues/75) | Shared, 500 high-profile reports | `principal-high-{a,b}-p3-b1` and `principal-high-{a,b}-p3-k3` | 12 | The same K=12 runs support Studies 1 and 3. The `k3` conditions use width one. |
| 4. Natural-workload placement | [#76](https://github.com/waterlooECE/SPARK-LLM/issues/76) | Frozen AF, 1,000 reports per AF selection | `af{01,02,03}-{a,b}-k{3,12,48}-b4` | 54 | Separate AF campaign; no controls borrowed from the 500-report studies. |
| 4. Natural-workload batching check | [#76](https://github.com/waterlooECE/SPARK-LLM/issues/76) | Shared, 500 natural reports | `principal-natural-{a,b}-p3-b{1,4}` | 12 | All four conditions remain in Ecetesla after Study 9 moves. |
| 5. Execution policy | [#77](https://github.com/waterlooECE/SPARK-LLM/issues/77) | Shared, 500 high-profile reports | `principal-high-b-p3-b1` and `execution-policy-independent-chunks` | 6 | The same document-owned B runs support Studies 1 and 5. |
| 6. Workload size | [#78](https://github.com/waterlooECE/SPARK-LLM/issues/78) | Shared, nested 500/1,000/1,500 reports | `workload-scaling-n{500,1000,1500}-{a,b}-p3-b1` | 18 | The 1,500-report conditions also serve Study 7. |
| 7. Weak scaling | [#78](https://github.com/waterlooECE/SPARK-LLM/issues/78) | Shared, nested 500/1,000/1,500 reports | `workload-scaling-n500-{a,b}-p1-b1`, `workload-scaling-n1000-{a,b}-p2-b1`, `workload-scaling-n1500-{a,b}-p3-b1` | 18 | The same 1,500-report, three-GPU runs support Studies 6 and 7. |
| 8. Estimated-compute placement | [#77](https://github.com/waterlooECE/SPARK-LLM/issues/77) | Shared, 500 high-profile reports | `principal-high-{a,b}-p3-b1` and `estimated-compute-estimated-compute` | 9 | The same A/B runs support Studies 1 and 8; C is an additional condition. |
| 9. Input shape and batching | [#79](https://github.com/waterlooECE/SPARK-LLM/issues/79) | Separate Nebula campaign, 500 natural reports, one GPU | `s2048-b{1,2,4,8,12,15}` and `s{4096,8192,16384,24576,30720}-b1` | 33 | Uses its own Nebula baselines. No sharing with Ecetesla or AF. |

Braces abbreviate alternatives; each row in the CSV gives a complete name.
The split has **120 shared-programme runs + 54 AF runs + 33 Nebula
runs = 207 physical runs**. Adding the table's references gives 240 because
some shared-programme runs support several experiments. These are design
counts from the original planning map. The
[completed Experiment 9 comparison](../evidence/nebula-14b-comparison-run33/README.md)
contains 99 timings, one 33-run cohort per model. Its final comparison and
manifest supply the accepted run inventory for the three models.

The optional [width-four versus width-eight pilot](proposal/experiment-plan.md#optional-width-four-versus-width-eight-pilot)
is not scheduled in this table or CSV. If selected, freeze its own run identities
and mapping; do not interpret existing width-four rows as width-eight evidence.

## Controls measured once within the shared programme

| Canonical condition | Experiments that use its three repetitions | Other specification names for the same condition |
|---|---|---|
| `principal-low-a-p3-b1` | 1, 2 | None |
| `principal-low-b-p3-b1` | 1, 2 | None |
| `principal-high-a-p3-b1` | 1, 2, 3, 8 | `estimated-compute / equal-count` |
| `principal-high-b-p3-b1` | 1, 2, 3, 5, 8 | `execution-policy / document-owned`; `estimated-compute / token-balanced` |
| `workload-scaling-n1500-a-p3-b1` | 6, 7 | Both comparisons use this condition directly. |
| `workload-scaling-n1500-b-p3-b1` | 6, 7 | Both comparisons use this condition directly. |

For example, `r001-principal-high-b-p3-b1` supplies the same observed timing to
Studies 1, 2, 3, 5 and 8. Its second and third repetitions remain separate
observations. Reusing a failed control does not complete any dependent
comparison; a reviewed retry belongs to the same run's attempt history.

The 500-report high and weak-family manifests contain identical ordered
document records, but their manifest metadata and hashes differ. The compiler
currently keeps them separate. This map follows that rule and does not silently
merge their observations.

## When reuse is valid

The [programme compiler](../src/spark_llm_summarization/experiments/run_programme.py)
merges exact resolved configurations and manifest bytes within one fresh frozen
campaign. Hardware/runtime compatibility and the required capacity and workload
checks still apply. The [analysis protocol](../configs/experiments/large/analysis.json)
defines the comparisons.

- Use the declared comparison partners and the same repetition number. For
  example, a width-four observation needs its matching width-one control, not
  whichever timing was fastest.
- Keep workload content and order, model, prompts, generation controls, GPU
  allocation, partitioning and execution policy consistent except for the
  variable being compared. Retain start-time gaps and resource changes.
- Share the original run and its validation records. Keep all attempts and the
  recorded retry or exclusion decisions; do not copy a timing under a new run ID.
- AF's frozen 1,000-report measurements do not replace 500-report controls.
  Historical 48-report results also remain separate evidence.
- Nebula Study 9 uses one GPU and its own runtime. Even `s2048-b1` and
  `s2048-b4` need fresh Nebula measurements; their Ecetesla counterparts are not
  interchangeable controls.

Matching a few parameters or using the same documents is insufficient for
cross-campaign reuse. Any additional reuse needs a declared, reviewed comparison
before execution; this map does not authorize it.

## Find a run after upload

Open `results/` in the [Google Drive project folder](https://drive.google.com/drive/folders/1xZs7jxTpTjHfzB8Cs7va9jDOSG0MH63H?usp=sharing)
and use the mapping table to select the results for your experiment. The folder
link does not establish that every planned run has been uploaded or accepted.

Within that project folder, the uploader's run directories follow:

```text
results/<study-directory>/<campaign-id>/runs/<run-id>/attempt-0001/
```

The CSV's `cloud_run_directory` paths start with `results/`, relative to the
linked Google Drive project folder.

The completed AF upload is an exception: its raw and analysis archives are under
`results/af-natural-20261103/f072c4787eaccd04933e/complete/bundles/`. The
[results guide](guides/find-results.md#af-results-af-natural)
explains which archive to download and how to locate individual runs inside it.

Identify evidence by **campaign ID + run ID + attempt number**. A run name alone
does not distinguish fresh campaigns. The CSV's `cloud_run_directory` gives AF's
recorded archive directory; other cohorts use path templates. These are not
sharing links or claims that every planned run has an uploaded result.

For example, AF's `r001-af03-b-k12-b4` is Study 4, repetition one, AF03,
token-balanced placement, K=12 and width four. Its retained campaign ID is
`f072c4787eaccd04933e`. The CSV includes all 54 AF run IDs and their frozen order;
it contains no completion status inferred from local snapshots.

The uploader retains the frozen `plan.json` inside the campaign's frozen-input
bundle. Shared plans also retain `run_programme` experiment membership and
source-condition aliases. Each run upload has an `upload-complete.json` receipt
with its campaign/run identity and file hashes. Upload verification establishes
file integrity; it does not establish scientific acceptance.

After [exporting a verified campaign](guides/result-exports.md), a shared campaign
has `tables/experiment-runs.csv`. Join it to `tables/runs.csv` using `campaign_id`
and `run_id` to obtain measurements. One run can have several experiment rows
in that export, while its timing appears once in `runs.csv`.

This repository's CSV is a planning index. The exporter generates its mapping
from the frozen campaign; use that mapping for analysis. The uploader now
publishes a separate generated map at
`<campaign-id>/index/<mapping-sha256>/experiment-runs.csv`, with its checksum.
It takes shared memberships from the frozen programme and explicit standalone
study numbers from the captured controller request. AF is labelled Study 4 and
the Nebula input-shape preset is labelled Study 9. The original frozen bundles
remain unchanged. The map covers all planned runs; execution and acceptance
are recorded separately. See the [cloud-backup guide](guides/server-controller.md).

## Read the run-name table

- `cohort` separates `shared-500`, `af-1000` and `nebula-500`.
- `experiment_numbers` lists every study that uses the physical run.
- `cloud_run_directory` starts under `results/` in the Google Drive project
  folder. It is empty for Study 9, whose Nebula results are provided separately.
- `run_name` is the actual AF ID or a planned name for an unfrozen/unselected
  campaign. `identity_state` distinguishes these cases.
- `campaign_id` and `order_index` are filled only for the frozen AF plan. Study 9
  has several local prepared instances; this map does not select one by date.
- Workload and control columns make similar-looking conditions distinguishable.
  `source` and `source_sha256` bind each row to the inspected plan or component
  specification. Planned mappings must be checked against the selected frozen
  plan before execution or analysis.

See the [experiment descriptions](experiments.md),
[team task index](../TASKS.md) and
[bundle verification guide](guides/result-bundles.md) for the surrounding work.
