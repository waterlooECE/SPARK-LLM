# Publication evidence map

This map describes the [paper source](report.tex) and
[presentation](../presentation/presentation.pptx). The
[figure selection guide](how-to.md) explains the editorial decisions.
E01–E28 identify findings. F labels below identify the earlier figure assets;
printed caption numbers can change as figures are added. Use asset names and
LaTeX labels to locate figures in the current paper. These references do not
replace original campaign or run IDs.

The [129-run register](data/run_register.csv) gives original timing and
resolved-configuration members for every repetition. [Claim sources](data/claim_sources.json)
give the run sets for findings. [Shared comparison data](data/comparison_data.json)
retain new numerical series, per-document quality records and manifest members.
The [presentation register](../presentation/data/evidence-register.json) joins each
used native chart to original run/configuration rows and slide numbers. It
includes the separate 27-run chunk-size cohort through its checked original
receipts; the historical CSV above retains its 129-run scope. The separate
[input-shape evidence](../../evidence/input-shape-benchmark/README.md) adds nine
accepted runs. The [larger natural-workload checkpoint](../../evidence/af-natural/README.md)
adds 54 jobs. The [Nebula input-shape study](../../evidence/nebula-input-shape/README.md)
adds 33 jobs on 500 reports and one GPU, bringing the nine-cohort inventory to
252 accepted runs. The separate [1,024-token cohort](../../evidence/nebula-input-shape-1024/README.md)
adds 33, bringing ten cohorts to 285 accepted runs. The completed matched 7B
cohort adds 33 more, for 318 across eleven cohorts; E26 reuses the existing
1.5B observations and does not count them twice. E28 compares the 14B results
with the checked 1.5B and 7B records, bringing the inventory to 351 jobs.
Earlier
84-, 120-, 129-, 156- and 165-run records retain their original scopes.

The map distinguishes execution acceptance from output preservation. Batching
comparisons retain an inconclusive quality-preservation decision when text changes.

## Original campaign and artifact register

| Original campaign | Identity and scope | Original retained sources |
|---|---|---|
| Principal | `fc9c2feb908d5e168fa8`; 24 conditions, 72 runs, repetitions 1–3 | [`principal.tar.gz`](../../evidence/full-study/principal.tar.gz), its `.sha256`; [`study.json`](../../evidence/full-study/study.json), [`runs.csv`](../../evidence/full-study/runs.csv), [`validation.json`](../../evidence/full-study/validation.json) |
| Natural | `d92d0913946d2312cb8e`; four conditions, 12 runs, repetitions 1–3 | [`natural.tar.gz`](../../evidence/full-study/natural.tar.gz), its `.sha256`; same joined full-study diagnostics |
| Execution policy | `2cae44c5ac95a36f61c0`; two conditions, six runs, repetitions 1–3 | [`campaign.tar.gz`](../../evidence/execution-policy/campaign.tar.gz), [`execution-policy-pairs.csv`](../../evidence/execution-policy/export/tables/execution-policy-pairs.csv), [`stage-diagnostics.json`](../../evidence/execution-policy/stage-diagnostics.json), [`quality-report.json`](../../evidence/execution-policy/quality/quality-report.json) |
| Workload size / weak scaling | `146fc453b9c1518ee06b`; ten conditions, 30 accepted runs, repetitions 1–3 | [`campaign.tar.gz`](../../evidence/workload-scaling/campaign.tar.gz), [`analysis.json`](../../evidence/workload-scaling/analysis.json), [`quality-report.json`](../../evidence/workload-scaling/quality/quality-report.json), [`run-register.csv`](../../evidence/workload-scaling/run-register.csv). The quota-interrupted first attempt and successful explicit retry remain retained. |
| Compute placement | `227ec603ab2b17f4d49c`; three conditions, nine runs, repetitions 1–3 | [`campaign.tar.gz`](../../evidence/estimated-compute/campaign.tar.gz), [`analysis.json`](../../evidence/estimated-compute/analysis.json), [`quality-report.json`](../../evidence/estimated-compute/quality-report.json), [`runs.csv`](../../evidence/estimated-compute/runs.csv). Calibration is retained separately. |
| Chunk size / width-two batching | `e5d3e6fdb0cab112e29d`; 27 accepted runs, one OOM and two deferred repetitions | [Compact evidence](../../evidence/chunk-size-benchmark/README.md), original plan/configuration/timing receipts, complete-checkpoint checksum and retained quality requirements; E18 below. |
| Short-wide / long-scalar input | `a29b08707fe3b39580df`; three shapes, nine accepted runs, repetitions 1–3 | [Compact evidence](../../evidence/input-shape-benchmark/README.md), original plan/configuration/accepted/metrics/timing receipts, complete-checkpoint checksum and all nine required comparisons; E19 below. |
| Larger natural workloads | `f072c4787eaccd04933e`; eighteen conditions, 54 accepted 1,000-report jobs, repetitions 1–3 | [Compact evidence](../../evidence/af-natural/README.md), original plan/configurations/manifests/timing receipts, full audit and all 63 declared output comparisons; E20–E21 below. |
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

Each of the five raw campaign archives has a top-level `bundle-manifest.json` binding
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

| Finding | Paper section and assets | Actual run/configuration scope | Original evidence and calculation | Status and limit |
|---|---|---|---|---|
| E01. Main study execution integrity | Results opening; methodology scope | Principal 72 + natural 12; principal/natural rows in the run register; 48 reports/run | Raw acceptance, graph, calls, worker identities, native task and GPU sample records; full-study validation and reproduced exports. `84*48=4032` document executions; 28 conditions each with three runs. | Complete for retained executions. Does not test fault recovery or current server availability. |
| E02. Scalar placement effects | Results 5.1; Table 4; F3; abstract/conclusion | Principal `r001/002/003-<low/moderate/high>-<a/b>-p<1/2/3>-b1`; K=12, S=2048, FP16 | Raw `timing.json`; all 54 scalar rows in original `runs.csv`/joined observations. For each same-repetition A/B pair calculate `D=100*(T_A-T_B)/T_A`; report median/min/max of D and separate condition time medians. High p3 D: 11.38%, 7.80%, 8.29% (rounded in prose). | Complete descriptive three-pair comparisons. Different profiles contain different text; no isolated CV effect or universal advantage. |
| E03. Scalar strong scaling and GPU-time efficiency | Results 5.2; Table 5; F4 | Same 54 scalar runs, preserving each policy's frozen assignment across p | `S_p=T_1/T_p` within policy/profile/repetition; `E_p=S_p/p`; `Q=48/T_p`; `G=3600*48/(p*T_p)`. Aggregate paired S/E and per-run rates, not ratios of separately aggregated times. Three-GPU speedup extremes 2.42–2.86 after rounding. | Complete for p=1–3, 48-report scalar jobs. No batched strong or weak scaling claim. |
| E04. High-profile native completion tail | Results 5.3; F5a | `r001/002/003-high-a-p3-b1` and matching `high-b`; K=12 | Native task finishes joined by host; last minus second-last worker finish gives final-worker-only interval. Original worker/metric records yield A 32.695–99.345 s, B 2.302–21.613 s. Average drain is mean per-worker drain per run, then median over runs (48.8847 vs 15.4893 s). | Complete observed native-task diagnostic. Not physical GPU idleness or counterfactual saved time. |
| E05. Competitive K=3 control | Results 5.3; Table 6; F5b; abstract/conclusion | High p3 scalar A/B at `-b1` (K12) and `-kp` (K3); repetitions 1–3, twelve runs total | Original principal plan and raw timing. Compute condition medians/ranges and within-K paired D. A K3 median 392.7756 s vs B K12 392.7375 s. K3 B effects: -4.714%, -3.057%, +0.377%. | Complete selected control, measured in a later stage. Does not isolate time from partition-count treatment or prove best K globally. |
| E06. Batching speedup and interaction | Results 5.4; Table 7; F6; abstract/conclusion | Low/high principal plus natural; p3, K12; A/B × `-b1`/`-bhigh`; repetitions 1–3, 36 runs with shared scalar controls | Raw timings and `treatment_effects`/`batching_interactions`. Compute width-one/width-four ratio per policy and repetition. For interaction use `(T_A4-T_B4)-(T_A1-T_B1)` in seconds; negative means smaller A-minus-B contrast. Full speedup range rounds to 1.43–1.71. | Complete timing comparisons; stage-separated principal controls and changed outputs limit interpretation. |
| E07. Batch accounting, merge share and memory | Results 5.5; Table 8 | All 18 width-four runs, at p3 K12 | Physical batch IDs and chunk call records derive mean width = logical chunk calls / physical chunk batches. Padding = pad/(input+pad); EOS inactivity = inactive/(active generated+inactive). Merge share = summed scalar merge-generation durations / summed all-generation durations. Memory is maximum device-wide sample, divided by `2^30` for GiB. | Complete accounting at measured widths. Requested width != achieved width; sampling can miss instantaneous peaks; summed generation is not wall time. |
| E08. Natural-sample bounds | Results 5.4 and quality section; F6/F7 | All 12 natural runs; scalar/four, A/B, p3 K12 | Natural archive plan, uniform sample manifest, timings and quality. Compute D within each width/repetition; scalar signs differ, width-four D is positive in all pairs; interaction signs differ. | Complete selected natural check. Different volume/composition; the rule permits overlap but the four realized source sets are disjoint; not independent replication of each profile. |
| E09. Text changes and ROUGE | Results 5.6; tables `scalar-quality`/`quality`; F7 | All 84 main runs; 90 principal + 12 natural required comparisons | Original saved summaries/references plus required pair declarations in `configs/quality/study-fp16-20261031/`; regenerated required quality reports. 102 structural passes, 75 identical-text pairs, 27 inconclusive changed-text pairs. ROUGE uses stemming, macro F1, exact `rougeL` definition. F7 uses width-one-to-four r1 comparisons only after verifying identical within-condition outputs across all repetitions. | Overlap/text measurements complete; changed-text preservation remains inconclusive. Selected source checks establish factual errors (Q01–Q05 below), without a prevalence or semantic-equivalence estimate. |
| E10. Overhead and observed variation | Results 5.5; methodology and validity discussion | All 84 main observations; example `r001/002/003-high-a-p3-bhigh`; pre-run audit separately | Raw timing phases, native task/worker records and original full-study `control-audit.json`. Execution remainder is complete job minus execution span. Initialization, preparation and assignment retain separate units/boundaries. All observations included; example times 260.11/287.92/267.07 s. Controls gap calculated from same-repetition start wall times, 3.3–12.4 h for principal reused controls. | Complete reported timers/retained audit. No continuous interference monitor; absence of contamination is unverified and not claimed. |
| E11. Document-owned versus independent chunks | Results 5.7; table `execution-policy`; abstract/conclusion | `r001/002/003-document-owned` and `r001/002/003-independent-chunks`; separate campaign, high p3 K12 B1 FP16, token-balanced merges | Original execution-policy paired export and raw timings/traces; stage diagnostics. `100*(T_doc-T_chunks)/T_doc` per pair; median 0.05%, range -0.04% to +2.20% (rounded from full-precision times). Ordered graph/call and text equality checks pass. Stage gap from driver-clock boundaries; regroup bytes from native shuffle stages. | Complete three-pair execution-policy comparison. Different barriers/merge stages; no isolated placement ablation, batched comparison or equal-count comparison. |
| E12. Workload-size placement effect | Results 5.8; tables `size-workloads`/`size-effects`; F8a; S01 | Size campaign `r001/002/003-n16/32/48-a/b-p3-b1`, p3 K12 scalar FP16; 18 accepted runs | Raw timings/configurations in the new archive and `size-pairs.csv`. Compute `100*(T_A-T_B)/T_A` per repetition. At N16: -3.68%, +13.52%, +11.89%; N32: -1.10%, +12.15%, -2.10%; N48: +0.48%, +1.34%, +2.44%. `rerun-review.csv` retains all conditions and their native tails. | Complete descriptive comparison. Different content across sizes and from the principal high profile; no monotonic benefit, universal break-even, exclusions or mandatory reruns. |
| E13. Reduced weak scaling | Results 5.8; F8b--c; S02A/S02B; table `weak-execution` | Same campaign, N16/p1/K4, N32/p2/K8, N48/p3/K12, A/B, repetitions 1–3; 18 accepted runs, sharing six with E12 | `weak-scaling.csv` and exact raw run members. Compute `T(16,1)/T(16p,p)` within policy/repetition. Source tokens/GPU exactly 162752. Three-GPU ratios span 95.6–98.5%; A/B median 95.8%/98.3%. Execution-phase weak efficiencies are retained in [`weak_execution_data.json`](data/weak_execution_data.json), using the same declared baseline/run links. All 15 campaign A/B output comparisons pass with identical text. | Complete for one to three GPUs. Source content, generated tokens and merge demand differ slightly; no statistical equivalence or larger-cluster claim. One accepted one-GPU retry follows a quota pause. |
| E14. Combined runtime variation | Appendix: runtime variation; table `rerun-review`; native runtime-variation table | All 120 accepted runs across 40 conditions; four frozen campaigns, repetitions 1–3; 121 retained attempts | [`all-study-review/review.json`](../../evidence/all-study-review/review.json), [`condition-review.csv`](../../evidence/all-study-review/condition-review.csv), [`runs.csv`](../../evidence/all-study-review/runs.csv), [`attempts.csv`](../../evidence/all-study-review/attempts.csv). Each run links raw timing/metrics/configuration members. Rank `100*(max-min)/median` within condition. Native slide table is checked against the shared rounded source values. | Complete descriptive review, not a significance/skewness test. No exclusions or required reruns. The quota interruption already has a successful retry. All 120 declared structural comparisons pass; 93 identical-text passes and 27 inconclusive changed-text cases remain distinct from timing acceptance. |
| E15. Compute placement | Results: estimated compute; Table `estimated-compute`, F9; C25, supporting C23/C24 and D10 | Separate original-high A/B/C controls, p3 K12 width1 FP16, all nine runs | [`analysis.json`](../../evidence/estimated-compute/analysis.json), raw archive and named quality decisions; `100*(T_baseline-T_C)/T_baseline` within repetition. C/B savings +0.70%, +0.93%, -2.01%; task max/median 1.058–1.071 for C versus 1.131–1.154 for B. | All nine output pairs preserve identical text. No consistent C/B runtime gain. Four held-out calibration sources and variable worker tails limit interpretation. No timing exclusion or mandatory rerun. |
| E16. Generation stopping outcomes | Quality results; table `stopping`; native stopping table | All 84 main-study traces checked; displayed scalar cases are R1 A at p3 K12 for low/moderate/high/natural | [`diagnostics_data.json`](data/diagnostics_data.json) links run IDs to original result members. Read `plans.json:final_node_id` and the corresponding `raw/traces/*.jsonl` completed-call flags. Scalar final cap counts are 44/48, 38/48, 37/48 and 37/48. | Source-complete execution with a 256-token output budget. Cap hits mean no EOS within that budget, without establishing semantic quality or source truncation. Timing repetitions are not independent quality samples. |
| E17. Native task schedule and batch boundaries | Appendix: native diagnostics; F14; table `partial-batches` | All three high-profile scalar A/B p3 K12 repetitions; R1 width-four low/high/natural A/B for the boundary table | Same diagnostics record. Native launch/finish bounds come from each selected `metrics.json:document_tasks`. Actual chunk batch IDs are matched to ordered `plans.json`, `assignments.json` and `input-manifest.json` windows. | All 84 runs pass membership accounting. Intermediate windows account for 9–14 partial batches per displayed job, partitions for 8–12. Native spans and boundary counts do not measure GPU idle time or predict another schedule. |



E02's percentages in the table are displayed only to sufficient precision for
identification; full precision is retained in the run-level records and source
analysis. No inference is based on rounded values.


## Experiment 1 on 500 reports per profile

E29 covers all 54 successful Experiment 1 run IDs in shared campaign
`0fb6d67b6c0f8f2fac30`. The [analysis data](data/study-1-ecetesla.json) retain
the audited plan, accepted archive and configuration hashes, paired run IDs,
timing observations, partition-load and native-tail measures, and output hash
comparisons. Each same-policy scaling pair uses its own one-GPU baseline.
The A/B contrast uses the same profile, GPU count and repetition. The
three figures and the corresponding technical slides identify the observed
minima and maxima from three repetitions. The comparison is descriptive for
the selected host sets and workload profiles.

## Experiment 2 on 500 reports per profile

E30 covers all 24 accepted Experiment 2 run IDs in shared campaign
`0fb6d67b6c0f8f2fac30`, including 12 scalar controls shared with E29.
The [analysis data](data/study-2-ecetesla.json) retain the audited plan and
archive hashes, job times, physical chunk batch counts, generation timers,
output comparisons and matched run IDs. For each repetition, width-one and
width-four runs hold the profile and placement fixed. The placement interaction
subtracts the width-one A-minus-B time gap from the width-four gap in seconds.
Unchanged logical call counts and small ROUGE-L shifts accompany substantial
changes in final text. Repeated timings and their observed ranges provide
descriptive comparisons for the selected workloads and hosts.

## Experiment 3 on 500 high-variability reports

E31 covers all 12 accepted Experiment 3 runs in shared campaign
`0fb6d67b6c0f8f2fac30`. Six of the runs at K=12 also support E29 and
E30. The [analysis data](data/study-3-ecetesla.json) retain archive hashes,
matched run IDs, actual worker assignments and timing and output diagnostics.
Within each repetition, the partition comparison uses the policy's own K=3
baseline. The placement comparison holds K fixed, and the interaction
subtracts the K=3 A-minus-B time gap from its K=12 counterpart in seconds.
The timing estimates are descriptive for the retained repetitions and hosts.
The final summary hashes and logical generation counts agree across all
four conditions.

## Experiment 4 on 500 natural reports

E32 covers all 12 accepted jobs on the uniform AF01 subset in shared campaign
`0fb6d67b6c0f8f2fac30`. The [analysis data](data/study-4-ecetesla.json)
retain archive hashes, matched run IDs, physical batch counts, generation
timers and text and ROUGE-L comparisons. Width-one and width-four runs
are paired within each policy and repetition. A/B pairs hold width fixed.
The interaction compares the A-minus-B job-time gap in seconds across widths.
The subset shares 500 reports with the AF01 draw from E20–E21. The 54-job AF
campaign continues to supply the fixed-width placement and partition-count
comparisons on the three 1,000-report draws.

## Experiment 5 on 500 high-variability reports

E33 covers three matched execution-policy pairs in shared campaign
`0fb6d67b6c0f8f2fac30`. The [analysis data](data/study-5-ecetesla.json)
retain accepted attempt hashes, job times, native Spark task and shuffle
measurements, output and merge-graph hashes, and paired savings. The three
document-owned baselines also appear in the scaling, batching and partition
studies. Native regrouping counters describe shuffle bytes and elapsed time
between inference stages. They do not measure network latency separately.
The three pairs share the same reports, merge assignments and final text.
The E11 campaign uses a separate 48-report workload.

## Experiment 6 on 500 to 1,500 reports

E34 covers all 18 fixed-three-GPU runs in shared campaign `0fb6d67b6c0f8f2fac30`.
The [analysis data](data/study-6-ecetesla.json) retain the accepted archive
hashes, workload nesting, job and driver-phase timings, and the nine matched
pairs. The 1,500-report runs also serve as the endpoint of the separate
weak-scaling comparison. The complete-job contrast includes assignment
and preparation. The additional assignment cost compares the full B and A
assignment phases, while B's sorting and greedy steps have their own timers.
The paired seconds match the [team figure data](data/study-6-time-saved.json).

## Experiment 7 at 500 reports per GPU

E35 covers all 18 weak-scaling runs in shared campaign `0fb6d67b6c0f8f2fac30`.
The [analysis data](data/study-7-ecetesla.json) retain checked archive hashes,
the 500/1,000/1,500-report workload series and its one-/two-/three-GPU
runs, the accepted one-GPU baseline for each policy and repetition, and
whole-job throughput and efficiency at both timing boundaries. All six three-GPU
runs are also in E34. Relative efficiency uses the same-policy one-GPU
time divided by the matching job time. The absolute throughput rates
include startup, preparation and assignment. Both placement policies
produce identical final text at each size, and hashes also match for
reports shared across sizes.

## Experiment 8 on 500 high-variability reports

E36 covers all nine A/B/C runs in shared campaign `0fb6d67b6c0f8f2fac30`.
The [analysis data](data/study-8-ecetesla.json) retain checked archive hashes,
the disjoint calibration screen, paired whole-job effects, assignment phase
times and native partition-task and worker finish measurements. The six A/B
controls also support the earlier placement and scaling comparisons in this
campaign. The longest-to-median duration ratio is a per-run task statistic.
The driver finish gap uses the last two distinct workers. The final summary
hashes match across every policy and repetition. E15 retains the separate
48-report campaign.

## Source-checked summary counterexamples

These qualitative examples supplement E09 and E16. They use R1 scalar A,
three GPUs and K=12. Read `corpus.json` and `summaries.json` at each result
prefix below, selecting the stated `document_id`. `plans.json` supplies the
final node and `accepted.json:summaries` supplies its output hash. The saved
source/reference text, final strings and acceptance hashes were checked directly.
No output, overlap score or runtime was corrected to produce these examples.

| Case | Original archive and result prefix | Document ID | Verified observation |
|---|---|---|---|
| Q01 | [Principal](../../evidence/full-study/principal.tar.gz): `results/attempts/r001-high-a-p3-b1/attempt-0001/result/` | `GAO_GAO-11-299` | Source meets four of six legislative conditions; reference specifies two partly met. Output says "fails to meet six out of six legislative conditions," expands ERA as Electronic Records Act, and ends `With OMB`. One source chunk, no merge. Both saved variants repeat the six-of-six wording across 51 executions; those executions are not independent errors. [Official report](https://www.gao.gov/products/gao-11-299). |
| Q02 | [Principal](../../evidence/full-study/principal.tar.gz): `results/attempts/r001-moderate-a-p3-b1/attempt-0001/result/` | `GAO_GAO-14-417T` | Output attributes the permanent recovery-audit program and BBA health-status adjustment to the MMA, substitutes beneficiaries for providers' primary contact, changes the contract-termination hearing protection, and overstates completed consolidation. The same output occurs in 18 scalar executions. [Official report](https://www.gao.gov/assets/gao-14-417t.pdf). |
| Q03 | [Principal](../../evidence/full-study/principal.tar.gz): `results/attempts/r001-low-a-p3-b1/attempt-0001/result/` | `GAO_GAO-01-729` | Output reports no Asian/Eurasian targets, then lists those activities among missed targets and omits background checks from that list. Source FY2000 background checks are 4.81 million targeted / 4.49 million achieved. Its separate FY2001 5.05-to-4.54-million target adjustment is supported. Same output in 24 executions. [Official report](https://www.gao.gov/assets/gao-01-729.pdf). |
| Q04 | Principal, same high-profile prefix as Q01 | `GAO_GAO-10-850` | Source/reference emphasize safety-reporting thresholds, reporter protections and feedback. Final output mainly covers biosafety background and omits those central design lessons. No causal attribution to merging or a scheduler follows from this example. |
| Q05 | [Natural](../../evidence/full-study/natural.tar.gz): `results/attempts/r001-natural-a-p3-b1/attempt-0001/result/` | `CRS_R41416` | Source/reference cover radicalization, plots and enforcement challenges; final output focuses on appendix cases and ends `Convicted in February 200`. Its ending is present in the accepted output, rather than introduced by an export. |

These cases establish factual errors, coverage loss and incomplete endings in
specific accepted outputs. They do not estimate corpus-wide prevalence or a
semantic difference between policies/batch widths. A cap hit alone establishes
none of those defects. Exact-text preservation can preserve the same error.

## Workloads, calibration and graph evidence

All paths in this table are original archive members, preceded by the named
original archive, unless a direct local file is specified.

| Evidence | Original path and identity | Use and status |
|---|---|---|
| Low manifest | Principal: `results/inputs/workloads/a42070884c424950a1c1f3cf70060060552d254b96e2265e7927106680fe42a5.json` | Table 2 and F2; 48 unchanged reports, 488256 tokens; complete source-derived control. |
| Moderate manifest | Principal: `results/inputs/workloads/e65742b18496de85b7f37e28895ad361d36e7cfca77c738347a60f747e3af605.json` | Same use; complete. |
| High manifest | Principal and execution policy: `results/inputs/workloads/9a3b33bea9599123d066da43828e73cbbe0965ed6daa7ffcde19d754bc1bffb4.json` | Same use; complete. |
| Natural manifest | Natural: `results/inputs/workloads/e8c601a9f30d177f58e195be1a158e302395c70b684f0c598cc3ae54a4e704ad.json` | Natural rows/figures; 48 reports, 558451 tokens; complete. |
| Size-family manifests | Workload-size archive: `results/inputs/workloads/6630fb73cfc64d45d2a93506c665d0434c1297f3f0cf603cd870b59dd303d44e.json` (N16), `bd259e4878230c474f8743d289bb87c342c6a167fc9e7d14c5d6b531b748aa4e.json` (N32), `17795ded8b8c19d2b39e3ef6ddc4ee3e527b0f7d42f32726b24f07b067143977.json` (N48), same directory | Table 3 and F8. Tokens 162752/325504/488256, CV 0.866/0.870/0.867, GAO/CRS 5:3. Pairwise overlap is one report, not nested samples. Source hashes and original IDs are in `workload-scaling/analysis.json`. |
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
| F5 `tails-and-granularity` | C04, C05K3/C05K12 | High scalar p3, A/B at K12 and K3, repetitions 1–3; E04/E05 | Native finish differences; raw full-job times. The deck separates K stages and connects only within-stage A/B pairs. Tails are not physical GPU idle measurements. |
| F6 `batching-effects` | N01/N02 | Principal low/high and natural; A/B, p3 K12, widths1/4, FP16; 36 distinct jobs; E06/E08 | Three matched ratios per policy/workload. Interaction is (T_A4−T_B4)−(T_A1−T_B1), seconds. Every high interaction is negative; natural signs differ. Changed text and shared earlier controls qualify gains. |
| F7 `batching-quality` | C15/C20 and the scalar quality table | Same six width1/4 output contrasts, plus all required comparisons; E09 | Counts and macro ROUGE1/2/L deltas. Repeated identical output sets count once. All 102 structural checks pass; 75 text-preservation passes and 27 inconclusive changed-text pairs. |
| F8 `workload-scaling` | S01, S02A/S02B | Workload-size archive, all 30 accepted runs; E12/E13; exact shared arrays in `data/workload_scaling_data.json` | Nine size pairs and 18 weak ratios (including p1 reference ratios). The same six N48,p3 runs occur in both panels. Every repetition is retained. Dotted zero/one lines are mathematical references. |
| F9 `estimated-compute` | C25, supporting C23/C24, D10 and the compute-placement table | Nine runs in `227ec603ab2b17f4d49c`; fresh A/B/C controls on the original high manifest; E15 | Paired C savings relative to A/B, plus categorical native completion-tail points. Raw runtime values remain in the table and supporting slides. Shared arrays in `data/estimated_compute_data.json`; native tails do not measure GPU idle time. |
| F10 `source-lengths` | N06 | Four exact frozen workload manifests listed above | ECDF of 48 unchanged source lengths per profile. No inference repetitions. Natural volume/content differ; the four realized source sets are disjoint despite allowing overlap during natural selection. |
| F11 `quality-distributions` | N07--N09 | `study.json: quality.principal/comparisons` and `quality.natural/comparisons`; exact baseline/candidate IDs and per-document records in shared comparison data | Six ECDFs, 48 per-document width4-minus-width1 rougeL F1 changes each. Representative R1 after verifying R1–R3 text identity within each condition. Equal ROUGE does not imply equal text. No factuality or semantic acceptance claim. |
| F12 `batching-runtime` | C09A/C09B, C10A/C10B, C11A/C11B | Same 36 jobs as F6 | Report's categorical six-panel raw times retain every repetition and median, with no line between widths. Deck segments join matched repetitions at the two measured widths; smaller diamonds mark medians. Widths remain categorical. Horizontal offsets in the report only separate markers. |
| F13 `all-run-variation` | Vlow/Vmoderate/Vhigh, Vcontrols/Vnatural | All 84 original principal/natural observations, all 28 conditions; E10 | 100(T/condition median−1) per run. Exactly three values per condition; the variation axes span -15% to +15% so the natural-sample observations remain visible. No exclusions, inferred contamination, or replacement of slow observations. |
| F14 `native-task-timelines` | Paper supporting material | Original principal high-profile scalar A/B p3 K12, all three repetitions; E17 | Driver-clock launch/finish events for all twelve document tasks per run. Bars label original partition IDs. W1/W2/W4 identify the three original hosts. Exact spans and result-member prefixes are retained in `data/diagnostics_data.json`. |
| Additional `batch-widths` PDF/SVG/PNG | N03 | All 18 width-four runs, same p3 K12 FP16 controls; E07 | Physical batch-width histogram divided by physical batch count. Histograms verified identical within each condition; exact width counts retained in N03. Fractions count batches, not requests. Report Table 8 retains mean widths/accounting. |

Figures and tables are generated by
[`render_report_figures.py`](../../scripts/render_report_figures.py), using the
[`publication` package](../../src/spark_llm_summarization/publication/).
PDFs are print assets, SVGs are editable vector sources, and PNGs are previews.
The maintained [PowerPoint](../presentation/presentation.pptx) is the editable
source for the talk's native charts and diagrams. The
[supporting-results updater](../../scripts/update_calibration_presentation.mjs)
refreshes its supporting tables and input-shape charts without replacing earlier
chart workbooks. The [chart data](../presentation/data/chart-data.json) retain
the source arrays. Workbook coordinates use fifteen significant digits;
source records retain calculation precision. Retired authoring scripts are
identified by historical hashes in the presentation provenance; they are not
required for the maintained build.

Use chart and diagram IDs in the [presentation register](../presentation/data/evidence-register.json)
for slide locations. The register is regenerated from authored slide ownership,
so the mapping remains accurate when slides move. D02 uses the actual frozen
high-profile assignments. D03 explains scalar versus batched tensor calls. D07
shows the execution-policy boundary. D08 and D09 distinguish workload-size,
strong-scaling and weak-scaling controls. These are implementation schematics,
not measurements of time spent in each box.

## Evidence boundaries and local checks

The [combined review](../../evidence/all-study-review/README.md) independently
rechecks raw timing, acceptance, configuration and metrics for the original 120
registered runs, inventories their 121 attempts and retains their 40 conditions.
The separate compute-placement review adds nine accepted attempts across three
conditions, with its own complete raw-input and quality checks. Its standalone
input register is versioned beside the diagnostics; reproduction does not depend
on ignored publication working files.

The historical CSV register covers 129 accepted runs in separate cohorts: the original 84-run
main study, six execution-policy runs, 30 workload-size/weak-scaling runs and
nine compute-placement runs. The maintained presentation register also includes
the 27 chunk-size and nine input-shape runs, for 165 accepted timings.
Analysis uses stopped local copies; no server access or inference is involved.
The original interrupted size-study attempt remains retained, outside the
accepted timing set. No result establishes a universal workload-size break-even
point, weak scaling beyond three GPUs, quantization, deeper recursive
performance, alternative admission or a general compute-aware placement gain. No
continuous absence of interference is proven.

[`check_publication.py`](../../scripts/check_publication.py) verifies original
source hashes, slide ownership and all native chart coordinates against the
shared arrays, including scatter x values. The report build validates the
asset manifest before compilation. The presentation finalizer also checks
embedded workbook references, package integrity and geometry. These checks do
not establish new GPU execution or factual accuracy.

## Separate chunk-size cohort (E18)

The [compact evidence](../../evidence/chunk-size-benchmark/README.md) links
27 accepted runs in campaign `e5d3e6fdb0cab112e29d` to their original frozen
plan, configurations and monotonic timing receipts. Its manifest identifies the
complete raw checkpoint by checksum. The original 129-run register is unchanged.

The presentation's chunk-size design and result slides carry E18. Charts H01/H02
share that finding, which links all 27 accepted runs in the presentation register.

`figures/chunk-size-batching` and `tables/chunk-size-batching.tex` use all
three repetitions of `balanced-s{2048,4096,8192,12288}-b{1,2}` and
`balanced-s16384-b1`. The plotting source is
[`publication/chunk_sizes.py`](../../src/spark_llm_summarization/publication/chunk_sizes.py);
`data/chunk_size_data.json` retains exact plotted values and all 27 run IDs.
Runtime is derived from each saved monotonic timing receipt. Speedups divide
matched width-one by width-two times before aggregation. Calls and generated
tokens describe scalar work; memory is maximum reserved bytes divided by 2^30.

All 39 quality requirements remain in the evidence. The 33 available pairs
pass structural checks but change text; six pairs are unavailable. The overall
acceptance status remains failed. `balanced-s16384-b2` has one OOM and two
deferred runs; no chart substitutes a zero or excludes an accepted repetition.
The talk places this supporting study in its appendix. Width two means two
separate requests of up to 16,384 source tokens each. This failure is distinct
from the successful 32,000-token scalar and 2,000-token width-sixteen study below;
it does not establish a scalar context-length limit. Missing accepted memory
and quality values are shown as dashes, with the failure described separately.

## Separate input-shape benchmark (E19)

The [compact evidence](../../evidence/input-shape-benchmark/README.md) retains
campaign `a29b08707fe3b39580df`, all nine accepted observations and the original
receipts. The three run families are `r{001,002,003}-s2000-b1`,
`r{001,002,003}-s2000-b16` and `r{001,002,003}-s32000-b1`. Each processes the
same high 48-report manifest with B/p3/K12, FP16, a two-report FIFO window and a
256-token per-request output allowance.

`figures/input-shape-comparison`, `tables/input-shape-comparison.tex` and
[shared data](data/input_shape_data.json) preserve every repetition. Job times
come from original monotonic timing receipts. Ratios divide the named baseline
by the candidate within a repetition; the direct equal-source-token display uses
long-scalar time divided by wide-batch time (0.719–0.737). Original metrics bind
chunk/merge calls, generated tokens and batch histograms. Allocated, reserved and
sampled-device memory remain separate measures. Nominal 32,000 source tokens per full call do
not equate generated work or actual batch occupancy. Memory rankings vary by
metric and repetition; device sampling can miss instantaneous peaks.

All nine required comparisons pass structural validation, but preservation
remains inconclusive. Widening changes 19 of 48 final summaries; the long scalar
shape changes 45 relative to either short-input shape. Identical within-condition
outputs across timings do not provide independent quality repetitions. All
accepted timings remain included, with no variation-based mandatory reruns or
exclusions. The separate thirteen calibration observations add no benchmark runs.

`tables/input-shape-throughput.tex` and native table I04 use the shared
`throughput` record. Per-run rates are N/T, generated tokens/T, source tokens/T
and 3600N/(pT), with T from each original complete-job receipt. The visible table
reports medians and observed ranges for reports/s, generated tokens/s and
reports per allocated GPU-hour. Source-token rates remain in shared data. The
long condition has less generated work; these are whole-job rates, not GPU-kernel
throughput or a p=1 scaling baseline. The main talk's C21 view reports per-GPU
throughput, with E3 derived from the existing matched C06--C08 speedup series.

## Supporting input calibration

The `input-calibration` figure and three calibration/capacity tables are separate
from the benchmark register. [Shared data](data/calibration_data.json) retains
all thirteen single-run observations, output decisions and exact source hashes.
They are supporting appendix material, with no added benchmark repetitions.

| Source | Original evidence and controls | Publication use |
|---|---|---|
| `082ad8c49ede00bd0138`, nine conditions | [Input-shape records](../../evidence/input-volume-calibration/README.md), immutable `original/plan.json`, configs and accepted timing receipts; one repetition on sixteen reports, twelve output pairs | Figure panel (a), input-volume table; observed batch occupancy and changed work |
| `526e2bea83affc21ada7`, four conditions | [Larger scalar records](../../evidence/large-scalar-calibration/README.md), immutable `original/plan.json`, configs and accepted timing receipts; fresh 16,384-token control, three output pairs | Figure panel (b), larger-input table; no claimed ranking from single timings |
| Three synthetic invocations, every GPU | [Capacity proofs](../../evidence/large-scalar-capacity/README.md), unchanged original JSON and resolved configs, exact per-worker memory CSV and raw archive hashes | Capacity table; forced-output feasibility, distinct from natural-summary timing |

All fifteen calibration output comparisons pass structural validation but change
text. Preservation remains inconclusive. No factual-equivalence or larger-corpus
throughput claim follows from these records.


## Larger natural workloads (E20–E21)

Campaign `f072c4787eaccd04933e` adds 54 accepted jobs, eighteen conditions and
three timing repetitions to the earlier 165-run inventory. Each uses three GPUs,
1,000 reports, S=2048, maximum width four, FP16 and the two-report FIFO window.
The draws overlap and are not disjoint replications.

| Finding | Original records | Publication assets and calculation | Limits |
|---|---|---|---|
| E20. Small placement effects on larger natural workloads | [Frozen plan/configurations/manifests](../../evidence/af-natural/plan.json), original [runs](../../evidence/af-natural/tables/runs.csv), [paired policies](../../evidence/af-natural/tables/policy-pairs.csv), [workers](../../evidence/af-natural/tables/workers.csv), [attempts](../../evidence/af-natural/tables/attempts.csv), original monotonic receipts and [full audit](../../evidence/af-natural/audit.json) | `figures/af-placement`, `af-throughput`, `af-tails`; `tables/af-results.tex`; [shared data](data/af_data.json); native F01–F04/F07. Savings are `100*(TA-TB)/TA` within repetition; GPU throughput is `3600*1000/(3*T)`. Condition ranges use `100*(max-min)/median`. | All 54 accepted timings included. Two interruptions have successful retries. Effects −0.88% to +2.04%; start gaps 1.31–1.92 h. Fixed p=3 supplies no scaling baseline; native tails are not physical GPU idle time. |
| E21. Changed output under AF placement/partition treatments | [Declared comparisons](../../evidence/af-natural/requirements.json), [quality decisions](../../evidence/af-natural/quality.json), [per-condition document hashes and F1 scores](../../evidence/af-natural/document-scores.jsonl) | `figures/af-quality`; native F05/F06. All 63 named pairs are checked, including 27 A/B and 36 within-policy K3→K12/K48 pairs. Candidate-minus-baseline document scores reproduce paired means; hashes reproduce changed-text counts. | All structural checks pass; 164–197 changed summaries/pair. Preservation inconclusive; reference overlap is not factuality or equivalence. Within-condition repetitions have identical hashes/scores and are not independent quality samples. |

The [compact manifest](../../evidence/af-natural/manifest.json) binds retained
original bytes, analysis hashes and the raw archive identity. It retains about
4 MiB instead of copying the 1.25 GiB raw bundle into Git. Compact data reproduce
reported calculations and figures; raw traces and summary texts remain necessary
for fresh raw validation or rescoring. No original campaign output was rewritten.

## Nebula input shape (E22)

Campaign `2d503ecb2eccc4fdb76b`, instance
`nebula-input-shape-20261106T133859625738Z`, retains all 33 first-attempt
successes. Each uses the same 500 natural reports and one RTX PRO 6000
Blackwell Max-Q GPU. Run IDs are `r{001,002,003}-s2048-b{1,2,4,8,12,15}`
and `r{001,002,003}-s{4096,8192,16384,24576,30720}-b1`.

| Finding / asset | Original evidence and calculation | Limits |
|---|---|---|
| E22: short-batch and long-scalar throughput | [Analysis](../../evidence/nebula-input-shape/analysis.json), [receipts](../../evidence/nebula-input-shape/receipts.json), [plan](../../evidence/nebula-input-shape/plan.json). Complete-job time is `(finish_monotonic_ns-start_monotonic_ns)/1e9`; rates divide measured source or generated tokens by this time. Paired speedup divides each repetition's short scalar time by candidate time. `figures/nebula-input-shape`, `tables/nebula-input-shape.tex`, [shared data](data/nebula_data.json); native B01/B02. | Same 500 reports repeated, not independent workload samples. Long chunks change calls, merge graph and generated work. One GPU; no scaling-efficiency or cross-hardware speedup claim. |
| E22: occupancy, memory and quality | Same receipts' original work aggregates and worker identities; native B03; B04/B05 native tables. [Requirements](../../evidence/nebula-input-shape/requirements.json) retain all 45 pairs. Analysis includes per-pair changed counts and ROUGE-1/2/L difference statistics. | Mean physical chunk width excludes scalar merges. Reserved allocator peaks differ from sampled device memory. Every output pair changes text; preservation remains inconclusive. Timing repetitions repeat identical outputs and scores. |

The [manifest](../../evidence/nebula-input-shape/manifest.json) binds compact
records to the verified export, quality analysis and original per-run files.
It identifies the complete local snapshot archive
`20261107T161853166010Z.tar.gz` by checksum. Original source/configuration and
measurements remain unchanged; the compact selection occupies about 0.6 MiB.
`publication/nebula.py` validates coverage and timing/work consistency and
regenerates all new figures and tables through the normal publication command.

### Nebula saved-summary checks

The separate [quality review](../../evidence/nebula-input-shape/quality-review/README.md)
adds no benchmark observations. Its [screen](../../evidence/nebula-input-shape/quality-review/screen.json)
binds every original input and trace file to its checksum. The
[document-level flags](../../evidence/nebula-input-shape/quality-review/endings.csv)
identify R1 final chunk/merge nodes for all eleven conditions. All three
repetitions' accepted summaries and source/reference hashes were checked;
identical repeats are counted once per condition.

[NQ01–NQ08](../../evidence/nebula-input-shape/quality-review/cases.json) retain
exact summary text and source passages with character offsets and hashes.
They distinguish factual contradictions, confirmed unfinished endings and
central-content omissions from a supported claim and an unresolved ending
flag. Each case identifies its accepted run, result member, final node and
stopping statistics. All named summary hashes match repetitions 1–3.
These targeted examples establish defects without supplying an error-rate
estimate or replacing the frozen quality decisions. No automatic factuality
metric or human annotation score was added.

## Nebula output budget (E23)

The [compact comparison](../../evidence/nebula-output-budget/comparison.json)
contains eighteen single-timing pilots on the same 24 disjoint calibration
reports. The 256/512 screen is `nebula-output-budget-20261107T221722551857Z`;
the 1,024 screen is `nebula-output-budget-1024-20261108T144044172172Z`.
Groups are `qwen-{1p5b,7b}-o{256,512,1024}` with run IDs
`r001-s2048-b1`, `r001-s2048-b15` and `r001-s30720-b1`.

The [manifest](../../evidence/nebula-output-budget/manifest.json) binds the
comparison and [selected cases](../../evidence/nebula-output-budget/cases.json).
Each observation identifies its original campaign and includes the original
quality, stopping and work records' file hashes. All 36 original archive hashes
are retained. The offline comparison verifies each restored bundle, all source
and summary hashes, physical GPU identity and matched controls. It permits only
the output cap and merge-source ceiling to differ between budgets within a
model and input shape.

Paper table `nebula-output-budget` and native slide table B06 count final cap
hits directly from the saved ending screens. Mean ROUGE-1/2/L, job seconds,
generated work and reserved peaks come from the original quality reports and
metrics, without rescoring. NB01–NB04 link selected text and source passages to
hashes and character offsets. They show resolved endings, remaining clipping
and a repeated incorrect CIG amount, without estimating defect prevalence.

The selected common cap is 1,024, with a 31,687-token merge-source ceiling.
It reduces final cap hits but does not maximize ROUGE-L or establish factual
accuracy. The merge fan-in changes at 1,024 and the screens run separately;
single timings remain descriptive. These records do not replace the completed
500-report benchmark or admit every condition of a new benchmark cohort.

## Nebula 1,024-token follow-up (E24)

Campaign `16a2a67dfd6595ad7b6f` is a separate 33-run benchmark, not a replacement
for E22. It uses the same 500 source reports, eleven conditions, three timings,
pinned 1.5B model and physical GPU. Its output cap is 1,024 and merge-source
ceiling 31,687. Every paired speedup uses its own same-repetition 2,048×1 baseline.

| Claim or asset | Retained evidence | Interpretation limit |
|---|---|---|
| E24: complete-job rates and paired speedup | [Compact analysis](../../evidence/nebula-input-shape-1024/analysis.json), [original receipt projections](../../evidence/nebula-input-shape-1024/receipts.json), [plan](../../evidence/nebula-input-shape-1024/plan.json) and [manifest](../../evidence/nebula-input-shape-1024/manifest.json). Figures `nebula-input-shape-1024`, `nebula-1024-speedup-stopping`; native Q01/Q02/Q07; table `nebula-input-shape-1024.tex`; [shared data](data/nebula_1024_data.json). | All 33 first attempts succeed. Rates use complete-job time. The same reports are repeated; longer chunks change generated work and graph. No GPU-count scaling or cross-hardware causal claim. |
| E24: occupancy and resource use | Original metrics and worker records in the same receipts; native Q03 and figure `nebula-1024-occupancy`; native Q04 condition table. | Physical chunk width excludes scalar merges. Reserved allocator peaks differ from sampled device memory; utilization is not useful-token efficiency. |
| E24: output comparisons | [Requirements](../../evidence/nebula-input-shape-1024/requirements.json) retain all 45 declared pairs. Compact analysis retains changed-document counts and paired ROUGE difference statistics. | Structural validation passes; all pairs change text. Preservation remains inconclusive. Identical timing repetitions do not supply independent quality samples; factual consistency is not established. |
| E24: final-call stopping | [Screen](../../evidence/nebula-input-shape-1024/quality-review/screen.json), [document rows](../../evidence/nebula-input-shape-1024/quality-review/endings.csv) and their manifest. Native Q08 and Q06. The screen validates all 33 summary sets, then selects R1 once per condition. | The 5,500 condition/document pairs reuse 500 reports. Cap and lexical flags are not confirmed defect rates. Q06's historical comparison also changes merge ceiling and fan-in; it does not isolate an output-budget effect. |

The full snapshot archive SHA-256 is
`0b5dfef4c7aca03b59ea0a00a3f5637029dc4520908bcab2845e524ddd424d8a`.
The local experiment index and checksum-verified offload receipts locate the
original full data. Publication builds read compact inputs without server access,
model downloads or new inference.

## Automated Nebula quality pilot (E25)

The [automated publication subset](../../evidence/nebula-quality-metric-1024/README.md)
contains a uniform 24-report sample from E24, seed 852504. Its 72 R1
report/setting pairs contain 63 unique source/summary combinations; all score
successfully. It supplies no new benchmark timings or independent workload
replications.

| Claim or asset | Retained evidence | Interpretation limit |
|---|---|---|
| E25: automated source-consistency scores | Original automated [report](../../evidence/nebula-quality-metric-1024/report.json), [membership scores](../../evidence/nebula-quality-metric-1024/scores.csv), [backend](../../evidence/nebula-quality-metric-1024/backend.json) and [manifest](../../evidence/nebula-quality-metric-1024/manifest.json). Adapter `publication/nebula_quality.py` recomputes means and candidate-minus-baseline changes paired by report. Paper table `nebula-quality-metric.tex` and native table Q09 share [checked data](data/nebula_1024_data.json). | Descriptive scores, no calibrated GovReport pass threshold, independent human labels, condition ranking or semantic equivalence. All outputs use the 1,024-token cap; no factual-quality comparison with 256 tokens. |
| E25: evaluator truncation and score coverage | Same per-membership scores and original scoring report. Twenty-four of 63 unique evaluations truncate at least one source sentence during embedding; nine reports per setting are affected. No summary embedding or BART candidate/target truncation occurs. | All observations remain included. Score reuse is not an independent sample. Embedding/BART limits differ from the summarizer's output allowance. |

The original benchmark verdict remains inconclusive. The scoring method is
[LongDocFACTScore](https://aclanthology.org/2024.lrec-main.941/); its published
scientific-document evaluation does not calibrate a quality threshold for this
GovReport pilot.

## Retained Nebula comparison and driver-phase evidence (E26)

The [model-comparison manifest](../../evidence/nebula-model-comparison/manifest.json)
binds the [66 checked observations](../../evidence/nebula-model-comparison/comparison.json),
[driver phases](../../evidence/nebula-model-comparison/driver-phases.csv),
[90 structural output comparisons](../../evidence/nebula-model-comparison/quality-comparisons.csv)
and both final-call stopping screens. Campaigns are `16a2a67dfd6595ad7b6f`
and `cb10535052329e0c6f11`; each has eleven conditions and 33 first-attempt successes.

The local comparison verifies ordered source/reference hashes, every frozen
control except model identity, original accepted records and analysis provenance,
and the shared GPU UUID. Its timings and stopping records supply two of the
three matched cohorts in E28. Reproduction commands for E26 are
in the [comparison guide](../guides/compare-nebula-models.md) and
[findings](../findings.md#matched-15b-and-7b-model-cohorts).

## Source-length and batching traces (E27)

The [trace-analysis manifest](../../evidence/nebula-trace-analysis-three-models/manifest.json)
binds the 99 accepted jobs, 297 raw traces, 49,500 report timings and
16,500 report/condition medians. The
[analysis](../../evidence/nebula-trace-analysis-three-models/analysis.json)
records used-input hashes and all three quality verdicts. Publication
adapter `publication/trace_analysis.py` checks retained bytes, accepted run and
call counts, width histograms and source-group summaries against report medians.

| Finding | Checked publication assets | Interpretation limits |
|---|---|---|
| Report latency and generated work across source length | `trace-source-length`; native T01/T02/T09 latency and T05/T06/T10 generated work; [shared trace data](data/trace_analysis_data.json) | Three timings collapsed per report. Ten source-length bins of 50 reports. The paper shows report quartiles and the native slide charts show medians. Overlapping report latencies use a separate timing boundary from complete-job runtime. |
| Observed batch fill and scalar work | `trace-batching`; native T03/T04 fill and merge share; T07/T08/T11 unique generation timers | One shared fill curve for all three models. Separate chunk and scalar-merge timers show where generation time differs by model. Each tensor batch contributes once. |
| Long-input graph change | Both figures, [batch records](../../evidence/nebula-trace-analysis-three-models/batch-runs.csv) and report medians | Reports needing merges fall from 494 to 14, alongside 79–83% less generated work. The changed graph and outputs limit comparisons of fixed-work throughput and output preservation. |

Relative output preservation was inconclusive for all three models.
Source-grounded factuality, coverage and endings require a separate review. See the
[local reproduction procedure](../guides/analyze-nebula-traces.md).

## Matched 1.5B, 7B and 14B results (E28)

The [compact comparison](../../evidence/nebula-14b-comparison-run33/comparison.json)
binds all 33 accepted 14B attempts to the
[transfer manifest](../../evidence/nebula-14b-comparison-run33/manifest.json).
The 99 timings include E26's two smaller-model cohorts. The comparison validates the same
ordered source and reference pairs, frozen controls and physical GPU. The
retained retry history stays outside the successful-job timing comparison.

| Figure | Native slide charts | Data |
|---|---|---|
| `nebula-14b-performance` | P01/P02 | Complete-job times and paired speedups use each model and repetition's own scalar baseline. |
| `nebula-14b-work-memory` | P03/P04 | Generated tokens and PyTorch peak reserved memory. |
| `nebula-14b-output` | P05/P06 | Reference overlap and final-call cap hits across matched shapes. |
| `nebula-three-model-endpoints.tex` | P07 | Medians and final cap counts for three endpoint shapes per model. |
| `nebula-flop-estimates` | P08–P11 | Estimated generation rate and logical arithmetic per job across the width and chunk-size sweeps. |

The paper figures use condition medians and observed ranges. The slides
display medians. The [shared data](data/nebula_14b_data.json) bind plotted
values, range endpoints and table rows to all 99 timings.

The [FLOP estimate receipt](../../evidence/nebula-flop-estimates/verification.json)
binds the [per-run estimates](../../evidence/nebula-flop-estimates/runs.csv)
to pinned checkpoint configs and the accepted trace analysis. The
[shared chart data](data/nebula_flop_data.json) retain the medians and observed
ranges. Work is estimated from logical operations. Generation clocks count
each physical tensor batch once.

The 14B cap counts use final logical calls, which can be chunk or merge calls.
ROUGE-L F1 and final cap counts describe reference overlap and stopping.
All 45 declared 14B output comparisons passed structural validation, and
relative output preservation was inconclusive. The
[run 33 analysis](../../evidence/nebula-14b-comparison-run33/README.md) records
the effect of the final timing on the comparison.

## Source review of the longest 1.5B reports (E37)

The [compact review data](data/nebula-source-review.json) retain source
lengths, output hashes, rating categories and hashes of the review inputs.
The 14 reports include every benchmark input above 30,720 source tokens.
Coverage uses three shared source findings per report. Claim ratings use
two selected claims per output. The run IDs link to six accepted scalar
timings already in E28. The summary hashes match across timing repetitions.
The ratings come from a single assistant and describe only the reviewed
findings and claims.

## Experiment 9 related-work interpretation of E28 and E27

The reviewed [scope](../../research/experiment9-nebula/scope.md),
[experiment matrix](../../research/experiment9-nebula/experiment-matrix.md),
[comparison](../../research/experiment9-nebula/comparison.md) and
[conclusions](../../research/experiment9-nebula/conclusions.md) map the completed
1.5B/7B evidence to four selected works. The report and deck use the full
matched three-model comparison for their Nebula numerical results.

| Source and retained version | Experimental locations | Publication use and limit |
|---|---|---|
| [Parrot](https://www.usenix.org/conference/osdi24/presentation/lin-chaofan), OSDI 2024 proceedings | Section 8.2, Figures 11/14; PDF pp. 11–12 including cover | Application graph, chunk/output sweeps and task-group objectives. Between-system document latency differs from E26 complete-job width effects. |
| [Energy Considerations](https://aclanthology.org/2025.acl-long.1563/), ACL 2025 proceedings | Sections 2/3.1/3.3, Appendix E, Figures 2/5/10/11 | Controlled lengths, batch sizes and backend memory constraints. Energy ordinates are not numerical runtime speedups. |
| [BatchLLM](https://proceedings.mlsys.org/paper_files/paper/2026/hash/5b7ae1758452854dee4e962207d38304-Abstract-Conference.html), MLSys 2026 Industry Track | Sections 4.1–4.3.2, Figures 6/7/9/10 and Tables 1/2/4 | Offline prefix/token-supply mechanisms. Keep full-engine ratios separate from the Table 4 toggle and preserve its unstated units/GPU details. |
| [Multi-Request Workflows](https://arxiv.org/abs/2604.09611v1), full arXiv v1 | Sections 4–5, Figure 5; PDF pp. 18–20 | Chain latency, concurrency and OOM. Retain the throughput-clock ambiguity and distinguish this version from the published ACM article. |

The report adds a scoped related-work table and a discussion of the observed
plateau, checkpoint response and changed generated work. The deck adds two
main-talk slides and one supporting references slide, with editable text/table
content and source URLs in speaker notes. E28 and E27 provide the numerical
conclusions.
The [paper collection](../../research/experiment9-nebula/collection.md) records
original PDFs, download dates, pinned versions and checksums; local analysis
and claim-level records remain outside Git. The report bibliography retains the
three proceedings citations and explicitly pins the fourth to arXiv v1.
