# Publication evidence map

This map describes the [paper source](report.tex) and
[presentation](../presentation/presentation.pptx). The
[figure selection guide](how-to.md) explains the editorial decisions.
E01–E14 identify findings; F1–F12 identify final report figures. These labels
are publication references and do not replace original campaign or run IDs.

The [120-run register](data/run_register.csv) gives original timing and
resolved-configuration members for every repetition. [Claim sources](data/claim_sources.json)
give the run sets for findings. [Shared comparison data](data/comparison_data.json)
retain new numerical series, per-document quality records and manifest members.
The [presentation register](../presentation/data/evidence-register.json) joins each
used native chart to original run/configuration rows and slide numbers.

The map distinguishes execution acceptance from output preservation. Batching
comparisons retain an inconclusive quality-preservation decision when text changes.

## Original campaign and artifact register

| Original campaign | Identity and scope | Original retained sources |
|---|---|---|
| Principal | `fc9c2feb908d5e168fa8`; 24 conditions, 72 runs, repetitions 1–3 | [`principal.tar.gz`](../../evidence/full-study/principal.tar.gz), its `.sha256`; [`study.json`](../../evidence/full-study/study.json), [`runs.csv`](../../evidence/full-study/runs.csv), [`validation.json`](../../evidence/full-study/validation.json) |
| Natural | `d92d0913946d2312cb8e`; four conditions, 12 runs, repetitions 1–3 | [`natural.tar.gz`](../../evidence/full-study/natural.tar.gz), its `.sha256`; same joined full-study diagnostics |
| Execution policy | `2cae44c5ac95a36f61c0`; two conditions, six runs, repetitions 1–3 | [`campaign.tar.gz`](../../evidence/execution-policy/campaign.tar.gz), [`execution-policy-pairs.csv`](../../evidence/execution-policy/export/tables/execution-policy-pairs.csv), [`stage-diagnostics.json`](../../evidence/execution-policy/stage-diagnostics.json), [`quality-report.json`](../../evidence/execution-policy/quality/quality-report.json) |
| Workload size / weak scaling | `146fc453b9c1518ee06b`; ten conditions, 30 accepted runs, repetitions 1–3 | [`campaign.tar.gz`](../../evidence/workload-scaling/campaign.tar.gz), [`analysis.json`](../../evidence/workload-scaling/analysis.json), [`quality-report.json`](../../evidence/workload-scaling/quality/quality-report.json), [`run-register.csv`](../../evidence/workload-scaling/run-register.csv). The quota-interrupted first attempt and successful explicit retry remain retained. |
| Earlier scalar checkpoint | Same principal identity; 54 of the eventual 72 principal runs | [`length-scaling/`](../../evidence/length-scaling/) and [`length-scaling.json`](data/length-scaling.json). These observations overlap the completed principal campaign; do not add their counts. |
| Historical repetition one | Same principal identity; 18 scalar runs | [`principal.tar.gz`](../../evidence/full-study/principal.tar.gz), scalar `r001-*` run members. These are the same first-repetition observations within the completed campaign, not an additional run set. |

The primary report record is
[`completed-study.json`](data/completed-study.json). Its 84
observations equal the joined original `study.json` observations. The saved
offline analysis source is under
[`full-study/analysis-source/`](../../evidence/full-study/analysis-source/);
execution-policy exporter/quality/stage-analysis source is retained within its
own evidence directory. The workload-size archive contains its own frozen exporter
and quality source; its separate offline analyzer is under
[`workload-scaling/analysis-source/`](../../evidence/workload-scaling/analysis-source/).
A newer development checkout is not substituted for
the frozen inference source.

## Raw and derived evidence layers

Each of the four raw campaign archives has a top-level `bundle-manifest.json` binding
payload bytes by SHA-256. The campaign root inside the tar is `results/`.
Within that root:

- `plan.json` supplies actual campaign/condition/run IDs, repetition and order,
  input/configuration/assignment hashes, and exclusion rules.
- `inputs/workloads/*.json`, `inputs/configs/*.json` and
  `inputs/assignments/*.json` are frozen source-derived controls, not measured
  execution results.
- `attempts/<run_id>/attempt-0001/result/timing.json` contains the measured driver
  monotonic start/finish interval and phase timers. `raw/traces/*.jsonl` and
  `raw/spark-events/*` are the original event measurements.
- In the same result directory, `corpus.json`, `summaries.json`, `plans.json`,
  `resolved-config.json`, `worker-pool.json`, `partition-results.json` and
  `accepted.json` supply content, outputs, graph, process identity and acceptance
  evidence. `metrics.json` and `quality.json` are derived analyses of those
  artifacts, not independent raw measurements. The successful size-study retry
  uses `attempt-0002`; the register gives its exact path.
- Export CSV/JSON, the joined `study.json`, tables, percentages, scaling ratios,
  occupancy fractions and publication plots are further derived products.
  Native task-tail metrics derive from native finishes; they are not GPU-idle
  sensor measurements.

The run register gives the exact original timing/config member for each run;
replace the last basename to locate its other result artifacts. Extracted working copies remain outside the tracked publication directories.

## Finding-to-evidence mapping

| Finding | Revised section and assets | Actual run/configuration scope | Original evidence and calculation | Status and limit |
|---|---|---|---|---|
| E01. Main study execution integrity | Results opening; methodology scope | Principal 72 + natural 12; principal/natural rows in the run register; 48 reports/run | Raw acceptance, graph, calls, worker identities, native task and GPU sample records; full-study validation and reproduced exports. `84*48=4032` document executions; 28 conditions each with three runs. | Complete for retained executions. Does not test fault recovery or current server availability. |
| E02. Scalar placement effects | Results 5.1; Table 3; F3; abstract/conclusion | Principal `r001/002/003-<low/moderate/high>-<a/b>-p<1/2/3>-b1`; K=12, S=2048, FP16 | Raw `timing.json`; all 54 scalar rows in original `runs.csv`/joined observations. For each same-repetition A/B pair calculate `D=100*(T_A-T_B)/T_A`; report median/min/max of D and separate condition time medians. High p3 D: 11.38%, 7.80%, 8.29% (rounded in prose). | Complete descriptive three-pair comparisons. Different profiles contain different text; no isolated CV effect or universal advantage. |
| E03. Scalar strong scaling and GPU-time efficiency | Results 5.2; Table 4; F4 | Same 54 scalar runs, preserving each policy's frozen assignment across p | `S_p=T_1/T_p` within policy/profile/repetition; `E_p=S_p/p`; `Q=48/T_p`; `G=3600*48/(p*T_p)`. Aggregate paired S/E and per-run rates, not ratios of separately aggregated times. Three-GPU speedup extremes 2.42–2.86 after rounding. | Complete for p=1–3, 48-report scalar jobs. No batched strong or weak scaling claim. |
| E04. High-profile native completion tail | Results 5.3; F5a | `r001/002/003-high-a-p3-b1` and matching `high-b`; K=12 | Native task finishes joined by host; last minus second-last worker finish gives final-worker-only interval. Original worker/metric records yield A 32.695–99.345 s, B 2.302–21.613 s. Average drain is mean per-worker drain per run, then median over runs (48.8847 vs 15.4893 s). | Complete observed native-task diagnostic. Not physical GPU idleness or counterfactual saved time. |
| E05. Competitive K=3 control | Results 5.3; Table 5; F5b; abstract/conclusion | High p3 scalar A/B at `-b1` (K12) and `-kp` (K3); repetitions 1–3, twelve runs total | Original principal plan and raw timing. Compute condition medians/ranges and within-K paired D. A K3 median 392.7758 s vs B K12 392.7372 s. K3 B effects: -4.714%, -3.057%, +0.377%. | Complete selected control, measured in a later stage. Does not isolate time from partition-count treatment or prove best K globally. |
| E06. Batching speedup and interaction | Results 5.4; Table 6; F6; abstract/conclusion | Low/high principal plus natural; p3, K12; A/B × `-b1`/`-bhigh`; repetitions 1–3, 36 runs with shared scalar controls | Raw timings and `treatment_effects`/`batching_interactions`. Compute width-one/width-four ratio per policy and repetition. For interaction use `(T_A4-T_B4)-(T_A1-T_B1)` in seconds; negative means smaller A-minus-B contrast. Full speedup range rounds to 1.43–1.71. | Complete timing comparisons; stage-separated principal controls and changed outputs limit interpretation. |
| E07. Batch accounting, merge share and memory | Results 5.5; Table 7 | All 18 width-four runs, at p3 K12 | Physical batch IDs and chunk call records derive mean width = logical chunk calls / physical chunk batches. Padding = pad/(input+pad); EOS inactivity = inactive/(active generated+inactive). Merge share = summed scalar merge-generation durations / summed all-generation durations. Memory is maximum device-wide sample, divided by `2^30` for GiB. | Complete accounting at measured widths. Requested width != achieved width; sampling can miss instantaneous peaks; summed generation is not wall time. |
| E08. Natural-sample bounds | Results 5.4 and quality section; F6/F7 | All 12 natural runs; scalar/four, A/B, p3 K12 | Natural archive plan, uniform sample manifest, timings and quality. Compute D within each width/repetition; scalar signs differ, width-four D is positive in all pairs; interaction signs differ. | Complete selected natural check. Different volume/composition; may overlap targeted profiles; not independent replication of each profile. |
| E09. Text changes and ROUGE | Results 5.6; Tables 8–9; F7 | All 84 main runs; 90 principal + 12 natural required comparisons | Original saved summaries/references plus required pair declarations in `configs/quality/study-fp16-20261031/`; regenerated required quality reports. 102 structural passes, 75 identical-text pairs, 27 inconclusive changed-text pairs. ROUGE uses stemming, macro F1, exact `rougeL` definition. F7 uses width-one-to-four r1 comparisons only after verifying identical within-condition outputs across all repetitions. | Measurements complete; declared output-preservation decision inconclusive for changed text; semantic equivalence/factuality incomplete. |
| E10. Overhead and observed variation | Results 5.5; methodology and validity discussion | All 84 main observations; example `r001/002/003-high-a-p3-bhigh`; pre-run audit separately | Raw timing phases, native task/worker records and original full-study `control-audit.json`. Execution remainder is complete job minus execution span. Initialization, preparation and assignment retain separate units/boundaries. All observations included; example times 260.11/287.92/267.07 s. Controls gap calculated from same-repetition start wall times, 3.3–12.4 h for principal reused controls. | Complete reported timers/retained audit. No continuous interference monitor; absence of contamination is unverified and not claimed. |
| E11. Document-owned versus independent chunks | Results 5.7; Table 10; abstract/conclusion | `r001/002/003-document-owned` and `r001/002/003-independent-chunks`; separate campaign, high p3 K12 B1 FP16, token-balanced merges | Original execution-policy paired export and raw timings/traces; stage diagnostics. `100*(T_doc-T_chunks)/T_doc` per pair; median 0.05%, range -0.04% to +2.20% (rounded from full-precision times). Ordered graph/call and text equality checks pass. Stage gap from driver-clock boundaries; regroup bytes from native shuffle stages. | Complete three-pair execution-policy comparison. Different barriers/merge stages; no isolated placement ablation, batched comparison or equal-count comparison. |
| E12. Workload-size placement effect | Results 5.8; Tables 2/11; F8a; S01 | Size campaign `r001/002/003-n16/32/48-a/b-p3-b1`, p3 K12 scalar FP16; 18 accepted runs | Raw timings/configurations in the new archive and `size-pairs.csv`. Compute `100*(T_A-T_B)/T_A` per repetition. At N16: -3.68%, +13.52%, +11.89%; N32: -1.10%, +12.15%, -2.10%; N48: +0.48%, +1.34%, +2.44%. `rerun-review.csv` retains all conditions and their native tails. | Complete descriptive comparison. Different content across sizes and from the principal high profile; no monotonic benefit, universal break-even, exclusions or mandatory reruns. |
| E13. Reduced weak scaling | Results 5.8; F8b--c; S02A/S02B | Same campaign, N16/p1/K4, N32/p2/K8, N48/p3/K12, A/B, repetitions 1–3; 18 accepted runs, sharing six with E12 | `weak-scaling.csv` and exact raw run members. Compute `T(16,1)/T(16p,p)` within policy/repetition. Source tokens/GPU exactly 162752. Three-GPU ratios span 95.6–98.5%; A/B median 95.8%/98.3%. All 15 campaign A/B output comparisons pass with identical text. | Complete for one to three GPUs. Source content, generated tokens and merge demand differ slightly; no statistical equivalence or larger-cluster claim. One accepted one-GPU retry follows a quota pause. |
| E14. Combined runtime variation | Appendix A.1; Table 12; native runtime-variation table | All 120 accepted runs across 40 conditions; four frozen campaigns, repetitions 1–3; 121 retained attempts | [`all-study-review/review.json`](../../evidence/all-study-review/review.json), [`condition-review.csv`](../../evidence/all-study-review/condition-review.csv), [`runs.csv`](../../evidence/all-study-review/runs.csv), [`attempts.csv`](../../evidence/all-study-review/attempts.csv). Each run links raw timing/metrics/configuration members. Rank `100*(max-min)/median` within condition. Native slide table is checked against the shared rounded source values. | Complete descriptive review, not a significance/skewness test. No exclusions or required reruns. The quota interruption already has a successful retry. All 120 declared structural comparisons pass; 93 identical-text passes and 27 inconclusive changed-text cases remain distinct from timing acceptance. |



E02's percentages in the table are displayed only to sufficient precision for
identification; full precision is retained in the run-level records and source
analysis. No inference is based on rounded values.

## Workloads, calibration and graph evidence

All paths in this table are original archive members, preceded by the named
original archive, unless a direct local file is specified.

| Evidence | Original path and identity | Use and status |
|---|---|---|
| Low manifest | Principal: `results/inputs/workloads/a42070884c424950a1c1f3cf70060060552d254b96e2265e7927106680fe42a5.json` | Table 1 and F2; 48 unchanged reports, 488256 tokens; complete source-derived control. |
| Moderate manifest | Principal: `results/inputs/workloads/e65742b18496de85b7f37e28895ad361d36e7cfca77c738347a60f747e3af605.json` | Same use; complete. |
| High manifest | Principal and execution policy: `results/inputs/workloads/9a3b33bea9599123d066da43828e73cbbe0965ed6daa7ffcde19d754bc1bffb4.json` | Same use; complete. |
| Natural manifest | Natural: `results/inputs/workloads/e8c601a9f30d177f58e195be1a158e302395c70b684f0c598cc3ae54a4e704ad.json` | Natural rows/figures; 48 reports, 558451 tokens; complete. |
| Size-family manifests | Workload-size archive: `results/inputs/workloads/6630fb73cfc64d45d2a93506c665d0434c1297f3f0cf603cd870b59dd303d44e.json` (N16), `bd259e4878230c474f8743d289bb87c342c6a167fc9e7d14c5d6b531b748aa4e.json` (N32), `17795ded8b8c19d2b39e3ef6ddc4ee3e527b0f7d42f32726b24f07b067143977.json` (N48), same directory | Table 2 and F8. Tokens 162752/325504/488256, CV 0.866/0.870/0.867, GAO/CRS 5:3. Pairwise overlap is one report, not nested samples. Source hashes and original IDs are in `workload-scaling/analysis.json`. |
| Calibration manifest | Campaign `plan.json` calibration reference: `inputs/workloads/93f1bcd276276ba77367d6e003bad4d4b307c01f4f30d666ebd2eed89136d73a.json` | Eight reports; source-content exclusion checked against evaluation manifests. No benchmark repetition. |
| Historical capacity/calibration audit | [`capacity-calibration/audit.json`](../../evidence/capacity-calibration/audit.json); frozen condition controls in each campaign | Methodology: widths 1/2/4 and scalar merge-capacity checks. The saved local audit is read, not rerun; capacity does not extend to untested settings. The retained audit includes its original local location as historical provenance; it is not a runtime path. |
| Actual merge depth | Every retained run's `result/plans.json`, reached through the run register | All observed fan-ins are 124; evaluated reports have zero or one merge node, with three high-profile one-chunk reports. Complete source-derived graph check; deep recursive performance is unmeasured. |
| Implemented window/ownership behavior | Principal archive: `results/source/src/spark_llm_summarization/{execution/documents.py,summarization/batching.py,summarization/merge.py,partitioning/equal_count.py,partitioning/token_balanced.py}`; corresponding execution-policy frozen source for independent chunks | F1/system explanation. Current guides cross-checked against frozen source. An AST comparison records that the relevant functions preserve the same executable workflow, aside from removed unused imports and documentation/formatting differences. |

## Paper figures and presentation charts

| Report figure / generated source | Presentation location | Original evidence and configurations | Repetitions, calculation and limit |
|---|---|---|---|
| F1 `architecture` | D01--D03, D05, D07 | Frozen principal and execution-policy source/configurations; E01/E11 | Implemented dependency/ownership rules, not measured durations. Distinct execution paths, fixed two-report windows and scalar merges. Evaluated graphs have zero/one merge. |
| F2 `partition-loads` | C01 and D02 | Exact A/B assignments from principal archive; low/moderate/high K12 | Source-only partition sums, not GPU ownership or a runtime model. Assignment members are in `data/layout_sources.json`. |
| F3 `policy-effects` | C02/C03 and the scalar runtime table | All 54 principal scalar runs: profiles × A/B × p1/2/3, K12, width1, FP16; E02 | Three A/B pairs per setting. Calculate 100(T_A−T_B)/T_A before summary. Shapes and median/range in report; all pairs in deck. |
| F4 `strong-scaling` | C06--C08; C21 for rates | Same 54 scalar runs, fixed membership per policy; E03 | T(1)/T(p) within profile/policy/repetition. Report median and min/max preserve three order statistics; deck shows all ratios. No weak or batched scaling inference. |
| F5 `tails-and-granularity` | C04/C05 | High scalar p3, A/B at K12 and K3, repetitions 1–3; E04/E05 | Native finish differences; raw full-job times. K stages differ in time. Tails are not physical GPU idle measurements. |
| F6 `batching-effects` | N01/N02 | Principal low/high and natural; A/B, p3 K12, widths1/4, FP16; 36 distinct jobs; E06/E08 | Three matched ratios per policy/workload. Interaction is (T_A4−T_B4)−(T_A1−T_B1), seconds. Every high interaction is negative; natural signs differ. Changed text and shared earlier controls qualify gains. |
| F7 `batching-quality` | C15/C20 and the scalar quality table | Same six width1/4 output contrasts, plus all required comparisons; E09 | Counts and macro ROUGE1/2/L deltas. Repeated identical output sets count once. All 102 structural checks pass; 75 text-preservation passes and 27 inconclusive changed-text pairs. |
| F8 `workload-scaling` | S01, S02A/S02B | Workload-size archive, all 30 accepted runs; E12/E13; exact shared arrays in `data/workload_scaling_data.json` | Nine size pairs and 18 weak ratios (including p1 reference ratios). The same six N48,p3 runs occur in both panels. Every repetition is retained. Dotted zero/one lines are mathematical references. |
| F9 `source-lengths` | N06 | Four exact frozen workload manifests listed above | ECDF of 48 unchanged source lengths per profile. No inference repetitions. Natural volume/content differ and can overlap profiles. |
| F10 `quality-distributions` | N07--N09 | `study.json: quality.principal/comparisons` and `quality.natural/comparisons`; exact baseline/candidate IDs and per-document records in shared comparison data | Six ECDFs, 48 per-document width4-minus-width1 rougeL F1 changes each. Representative R1 after verifying R1–R3 text identity within each condition. Equal ROUGE does not imply equal text. No factuality or semantic acceptance claim. |
| F11 `batching-runtime` | C09A/C09B, C10A/C10B, C11A/C11B | Same 36 jobs as F6 | Report's categorical six-panel raw times retain every repetition and median, with no line between widths. Deck raw-time backup separates categorical widths and uses median diamonds. Horizontal offsets in the report only separate markers. |
| F12 `all-run-variation` | Vlow/Vmoderate/Vhigh, Vcontrols/Vnatural | All 84 original principal/natural observations, all 28 conditions; E10 | 100(T/condition median−1) per run. Exactly three values per condition; no exclusions, inferred contamination, or replacement of slow observations. |
| Additional `batch-widths` PDF/SVG/PNG | N03 | All 18 width-four runs, same p3 K12 FP16 controls; E07 | Physical batch-width histogram divided by physical batch count. Histograms verified identical within each condition; exact width counts retained in N03. Fractions count batches, not requests. Report Table 7 retains mean widths/accounting. |

Figures and tables are generated by
[`render_report_figures.py`](../../scripts/render_report_figures.py), using the
[`publication` package](../../src/spark_llm_summarization/publication/).
PDFs are print assets, SVGs are editable vector sources, and PNGs are previews.
The [`presentation builder`](../../scripts/build_presentation.mjs) creates editable
native charts and diagrams. Its [chart data](../presentation/data/chart-data.json)
retain the source arrays. Workbook coordinates use fifteen significant digits;
source records retain calculation precision.

Use chart and diagram IDs in the [presentation register](../presentation/data/evidence-register.json)
for slide locations. The register is regenerated from authored slide ownership,
so the mapping remains accurate when slides move. D02 uses the actual frozen
high-profile assignments. D03 explains scalar versus batched tensor calls. D07
shows the execution-policy boundary. D08 and D09 distinguish workload-size,
strong-scaling and weak-scaling controls. These are implementation schematics,
not measurements of time spent in each box.

## Evidence boundaries and local checks

The [combined review](../../evidence/all-study-review/README.md) independently
rechecks raw timing, acceptance, configuration and metrics for every registered
run, inventories all 121 attempts and retains all 40 conditions. Its standalone
input register is versioned beside the diagnostics; reproduction does not depend
on ignored publication working files.

This revision uses 120 accepted runs in separate cohorts: the original 84-run
main study, six execution-policy runs and 30 workload-size/weak-scaling runs.
Analysis uses stopped local copies; no server access or inference is involved.
The original interrupted size-study attempt remains retained, outside the
accepted timing set. No result establishes a universal workload-size break-even
point, weak scaling beyond three GPUs, quantization, deeper recursive
performance, alternative admission or a compute-aware placement gain. No
continuous absence of interference is proven.

[`check_publication.py`](../../scripts/check_publication.py) verifies original
source hashes, slide ownership and all native chart coordinates against the
shared arrays, including scatter x values. The report build validates the
asset manifest before compilation. The presentation finalizer also checks
embedded workbook references, package integrity and geometry. These checks do
not establish new GPU execution or factual accuracy.
