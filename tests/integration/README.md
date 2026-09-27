# Cluster Integration Jobs

Files in this directory are small executable validation jobs for Spark/GPU
behavior not covered by local unit tests.

Run a job from a checkout on `ecetesla1`:

```bash
env PYTHON_BIN="$PWD/.venv/bin/python"   ./scripts/submit_cluster.sh tests/integration/<job>.py
```

## Job shape

A cluster integration job must:

1. construct or load only the small input required by the component;
2. create/connect to Spark from the driver;
3. exercise the component on real executors when executor behavior matters;
4. assert the expected result;
5. stop Spark in `finally`;
6. print one clear success marker.

Job template:

```python
from pyspark import SparkContext


def main() -> None:
    sc = SparkContext.getOrCreate()
    try:
        # Build a tiny deterministic input.
        # Run the component through Spark.
        # Assert the expected result.
        pass
    finally:
        sc.stop()

    print("COMPONENT_CLUSTER_TEST_OK")


if __name__ == "__main__":
    main()
```

Do not put large workloads or benchmark loops in integration jobs. Measured
experiments belong to the experiment runner, not `tests/integration/`.
