# Short-chunk batch capacity

Both FP16 capacity invocations pass on all three RTX 3070 workers: widths
1/2/4/6 and widths 1/2/4/6/8, with 2,048 source tokens per chunk. Each invocation
tests uniform rows, full/half-length padded rows and the longest 32,000-token
scalar merge, forcing 256 generated tokens per request. Worker identity and
actual tensor width are checked. These checks do not measure natural-workload
throughput or establish summary quality.

| Invocation maximum width | Largest chunk-batch reserved peak | Largest reserved peak including merge |
|---:|---:|---:|
| 6 | 4.57 GiB | 6.71 GiB |
| 8 | 5.42 GiB | 7.02 GiB |

Reserved memory is a PyTorch allocator measurement, not total device use.
The pool was checked idle before each invocation and after collection. Storage
checks and launch/source verification are retained with the local control files.

`width-6.json` and `width-8.json` are unchanged original capacity proofs.
`memory.csv` exposes exact per-host bytes for every tested case.
`resolved-config.json` and `source-hashes.json` preserve the original controls
and source identity. `validation.json` identifies the retained files and raw
bundle checksums. Raw bundles, worker progress and logs remain outside Git under
`results/experiments/input-volume-capacity-20261102/`, with a verified local
`capacity.tar.gz` and checksum in each invocation directory.

The separate `occupancy-screen.json` replays saved 2,048-token high-workload
graphs and partition order through the CPU production batcher. It predicts mean
widths of 1.00, 1.87, 3.32, 4.76 and 5.57 for requested widths 1/2/4/6/8 under
the fixed two-report FIFO window. Every case preserves all 262 chunk calls and
matches the production dispatch oracle. This is a mechanism check; actual GPU
batch filling and throughput require complete-document execution.

The [input-volume guide](../../docs/guides/input-volume.md) describes the
long-input versus short-batch comparison. Passing eight short rows does not
reverse the earlier [16,384-token width-two OOM](../chunk-size-padding-capacity/README.md),
which uses a different padded tensor shape. Neither capacity record supplies a
measured benchmark repetition.

To revalidate the saved proofs without GPU work:

```bash
PYTHONPATH=src .venv/bin/python - <<'PY'
from pathlib import Path
from spark_llm_summarization.artifacts import read_json, file_sha256
from spark_llm_summarization.experiments.calibration import validate_capacity

root = Path("evidence/short-chunk-batch-capacity")
for name, expected in read_json(root / "validation.json")["files"].items():
    assert file_sha256(root / name) == expected, name

config = read_json(root / "resolved-config.json")
for width in (6, 8):
    validate_capacity(read_json(root / f"width-{width}.json"), config)
PY
```
