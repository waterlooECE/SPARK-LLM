# Larger-workload design evidence

These original CPU metadata records support the source-pool definition and
document-length characterization used by the larger-workload experiment plan.
They were copied byte-for-byte from the local experimental review.
[The manifest](manifest.json) records their original paths, sizes and SHA-256
checksums; [the verification receipt](verification.json) checks those copies.

| Record | Evidence |
|---|---|
| [Source-pool verification](af_source_pool_verification.json) | Original-source exclusions matched against the canonical index and archived workload manifests. |
| [Dataset characterization](current_dataset_characterization.json) | Token-length statistics for the distinct corpus and its eligible source pools. |
| [Raw source replay](dataset_source_replay.json) | Original CPU verification of all 17,519 training records, with zero recorded source/reference or token-count mismatches. |

Exact-source deduplication leaves 17,504 distinct nonempty sources. Excluding
24 calibration sources leaves a 17,480-source corpus that still includes
previous benchmark sources. Also excluding those 285 benchmark sources leaves
the 17,195-source fresh pool used for AF01–AF03. Each AF manifest selects 1,000
documents; their union contains 2,808 distinct sources.

The tracked [AF manifests](../../configs/workloads/af/) retain those selections.
The remaining studies use the [reduced inputs](../../configs/workloads/reduced-500/README.md),
with settings in the [experiment plan](../../docs/proposal/experiment-plan.md).
Use the [AF source-selection replay procedure](../../docs/guides/data-preparation.md#fresh-natural-workloads)
to reproduce those original selections from the pinned index. Reduced inputs
have their own reduction replay in the linked workload description.
The retained records are CPU evidence, not GPU timings or proof that a larger
workload improves performance or timing stability.

Original path strings inside the JSON remain historical provenance metadata.
They do not make the ignored review directory a runtime dependency. The
maintained replay tool derives exclusions from tracked original experiment
records and validates the tracked AF selections independently.

The [500-report compute-cost screen](compute-cost-high-500/README.md) checks
policy-C eligibility for the reduced high-profile target. The earlier
[1,000-report screen](compute-cost-high-1000/README.md) retains its original target.
Both use the unchanged fitted model and original calibration observations.
