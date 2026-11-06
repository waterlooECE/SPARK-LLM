# Larger matched workloads

These 1,000-report inputs are retained parents for the
[current reduced workloads](../reduced-500/README.md). Current non-AF presets use
those 500-report profiles and their 500/1,000/1,500-report nested family. Keep the
parent bytes unchanged so the reduction can be replayed.

Each manifest contains 1,000 complete, unchanged GovReport reports. The three
profiles have identical GAO/CRS counts (628/372) and 10,163,860 source tokens.
Their achieved length CVs are 0.099874, 0.497192 and 0.974319.

| Profile | Documents | Target CV | Achieved CV |
|---|---:|---:|---:|
| [Low](low-1000.json) | 1,000 | 0.10 | 0.099874 |
| [Moderate](moderate-1000.json) | 1,000 | 0.50 | 0.497192 |
| [High](high-1000.json) | 1,000 | 1.00 | 0.974319 |

The ordered selections use seed 845001 and the existing nearest-lognormal-target
selector, followed by whole-report swaps to match source-token totals. Selection
proceeds low, moderate, high, excluding earlier selected sources. All 3,000
sources are distinct and exclude the 24 calibration and 285 earlier benchmark
sources. The 17,195-source eligible pool is the same declared pool as the AF
manifests; these are length-targeted selections rather than natural samples.
They may overlap AF selections; exact pairwise overlaps are recorded in the
selection recipe and do not supply independent timing or quality observations.

[Selection recipe and checksums](selection.json) retain exact controls, source
identities, input and implementation hashes. The pinned corpus index is generated
through the [data preparation guide](../../../docs/guides/data-preparation.md).
The canonical index SHA-256 is
`91bd04eab697049ab8b646eb3f2304e0e2d1b6ce8038eb0708ddc6d2566486df`.

Keep the exact ordered manifests for experiment reproduction. They are CPU
selection inputs, not measured summaries, GPU capacity evidence or a frozen
benchmark campaign. Preparation and real inference validation remain separate.

## Workload-size family

Experiments 6 and 7 use the strict weak-scaling family below. The size-only
selection here retains its separate CPU construction and matching evidence.

The size-only family has [1,000](size-1000.json), [2,000](size-2000.json) and
[3,000](size-3000.json) documents, with exact nested prefixes. Its first 1,000
ordered document records equal the high-variability selection above. Source
volumes are 10,163,860, 20,327,720 and 30,491,580 tokens. The family preserves
628 GAO / 372 CRS per 1,000-document block.

[Size selection and verification](size-selection.json) records its family ID,
checksums, distribution bounds and source overlaps. These manifests pass the
existing workload-size checks; they are not strict weak-scaling inputs. A bounded
100-seed CPU construction failed the required block-CDF distance of 0.05, despite
matching token and inference-call demand. No tolerance was relaxed.

Family annotations give `size-1000.json` a different manifest checksum from
`high-1000.json`, despite identical ordered document records. Shared experiment
conditions must reference the same manifest before freezing. Preparation and
actual GPU checks remain separate from this metadata verification.

## Weak-scaling family

The strict weak-scaling inputs contain [1,000](weak-1000.json),
[2,000](weak-2000.json) and [3,000](weak-3000.json) documents with exact nested
prefixes. The first block retains the high-1000 ordered records. Each block has
628 GAO / 372 CRS and exactly 10,163,860 source tokens.

[Weak selection and verification](weak-selection.json) retains the bounded
construction, seed 856001 and every accepted bound. The maximum pairwise global
length-CDF distance is 0.025, within the declared 0.05 limit. Per-block relative
chunk and merge deviations are at most 0.0244% and 0.0693%, within 2% and 1%.

This method assigns global length targets between sources under fixed source
margins; source-conditional length distributions may differ. It passed the
first of ten predeclared candidate seeds. The earlier 100-seed method failed
its strict CDF gate and remains recorded separately without relaxed bounds.

The weak family is a different selection from the size-only family above.
Use exactly the same weak manifests in both comparisons when sharing size/weak
conditions. These checks establish source-metadata matching, not real model
capacity or measured weak-scaling performance.
