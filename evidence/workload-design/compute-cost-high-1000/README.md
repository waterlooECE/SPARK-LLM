# Compute-cost screen for the larger high workload

The [screen](screen.json) reuses the unchanged
[fitted model](../../compute-cost-calibration/model.json) and its original held-out
calibration observations. It evaluates source-only placement for the new
[1,000-document high manifest](../../../configs/workloads/large/high-1000.json)
at K=12. No new model inference or evaluation timings enter the screen.

The [verification record](review.json) retains input hashes, source compatibility
and the result of policy-evidence validation against the scalar AF controls.
The held-out compute estimate improves on the token baseline and changes the
target partition groups. This permits the declared policy-C experiment; it does
not establish a GPU performance gain or current hardware compatibility.

Original calibration, coefficients and previous target screens remain unchanged.
