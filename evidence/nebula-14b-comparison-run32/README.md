# Matched Nebula comparison through run 32

This selection extends the [earlier comparison](../nebula-14b-comparison/README.md)
with `r003-s30720-b1`, the third 14B timing at 30,720 source tokens and width
one. The new [comparison](comparison.json) reuses the checked 1.5B and 7B
cohorts and the earlier 14B records. The [manifest](manifest.json) binds the
comparison to the verified local snapshot, the server acceptance record and
the incremental transfer checksums.

The 14B endpoint has a median complete-job time of 6,301.72 seconds and an
observed range of 6,294.04 to 6,304.76 seconds. The median paired speedup is
3.0824. All three timings produce the same summary set, with 110,451 generated
tokens and zero final calls reaching the cap. ROUGE-L measures reference
overlap. The comparison records stopping behavior separately.
