# Compute-cost screen for the 500-report high workload

The [screen](screen.json) applies the unchanged
[fitted model](../../compute-cost-calibration/model.json) to the
[500-report high manifest](../../../configs/workloads/reduced-500/high-500.json)
at K=12 and placement seed 42. It revalidates the three original held-out
calibration runs. It uses no target timings and does not refit coefficients.

Held-out MAE remains 2.607 seconds for the compute model versus 10.041 seconds
for the token baseline. C changes the target partition groups, passing the
policy-evidence gate. The twelve held-out observations repeat four documents.
These estimates do not establish a GPU performance gain;
current runtime and GPU admission checks remain necessary.

The [verification record](review.json) binds the model, target and archive hashes.
The earlier [1,000-report screen](../compute-cost-high-1000/README.md) retains its
original target and is not used to admit the reduced workload.

To reproduce the screen in a new directory, extract the retained calibration
archive with the [bundle tool](../../../docs/guides/result-bundles.md), then use
`scripts/screen_compute_cost.py screen` with the three extracted
`*cost-validation/attempt-0001/result` directories, the fitted model and this
target manifest. Use K=12 and seed 42. Check the result with
`validate_policy_evidence(..., require_screened_target=True)` through campaign
preparation before measuring policy C.
