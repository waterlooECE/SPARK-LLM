# Experiment 9 with the completed 14B cohort

The [comparison](comparison.json) contains 99 accepted jobs, three timings
for each of eleven input shapes at each model size. The 1.5B, 7B and 14B
cohorts use the same ordered 500 GovReport documents, one physical GPU and a
1,024-token output cap. Speedups pair each timing with the same model and
repetition's 2,048-token scalar baseline. The [manifest](manifest.json) binds
the comparison to the verified transfer, full audit and final analysis.

## Effect of run 33

The final run, `r003-s2048-b8`, took 11,421.90 seconds at 2,048 source tokens
and requested width eight. Its addition changes the 14B width-eight condition.
The table gives the size of the change relative to the first two timings.

| 14B width-eight statistic | Before run 33 | All three timings |
|---|---:|---:|
| Median job time (s) | 11,442.81 | 11,432.33 |
| Observed range (s) | 11,432.33–11,453.29 | 11,421.90–11,453.29 |
| Median paired speedup | 1.6968× | 1.6992× |

The median falls by 10.48 seconds (0.09%). The new run matches the other two
in summary text, 650,101 generated tokens, 33.68 GiB peak allocator reserve,
0.18671 ROUGE-L F1 and two final calls reaching the token cap.

The runtime rankings hold across all eleven shapes. The 30,720-token scalar
setting stays fastest for all three models. For 14B it takes a median of
6,302 seconds, a 3.08× paired speedup with 83.1% fewer generated tokens.
For short inputs, increasing 14B width from twelve to fifteen improves median
time by 0.55% and increases peak reserve from 36.59 to 39.26 GiB.

The full audit passed. All 45 declared output comparisons passed structural
validation. Relative output preservation was inconclusive.
