from copy import deepcopy
from pathlib import Path
import unittest

from spark_llm_summarization.experiments.calibration import (
    budget_key,
    summarize_costs,
    validate_capacity,
    software_signature,
)
from spark_llm_summarization.config import load_config

ROOT = Path(__file__).resolve().parents[2]


class CalibrationTests(unittest.TestCase):
    def setUp(self):
        self.config = load_config(ROOT / "configs/default.toml")
        self.config["execution"]["gpu_workers"] = 1

    def test_budget_requires_exact_workload_config_and_software(self):
        a = budget_key("manifest", self.config, {"src/a.py": "one"})
        changed = deepcopy(self.config)
        changed["execution"]["gpu_workers"] = 2

        for other in [
            budget_key("other", self.config, {"src/a.py": "one"}),
            budget_key("manifest", changed, {"src/a.py": "one"}),
            budget_key("manifest", self.config, {"src/a.py": "two"}),
        ]:
            self.assertNotEqual(a, other)

        self.assertEqual(
            software_signature(
                {
                    "source/src/a.py": "one",
                    "source/uv.lock": "lock",
                    "source/scripts/a.py": "script",
                }
            ),
            {"src/a.py": "one", "uv.lock": "lock"},
        )

    def test_startup_is_not_added_twice_and_reserve_is_explicit(self):
        costs = summarize_costs(
            [{"job_seconds": 100, "launcher_extra_seconds": 10}],
            count=3,
            p=2,
            reserve_fraction=0.2,
        )

        self.assertAlmostEqual(costs["planned_job_gpu_hours"], 600 / 3600)
        self.assertAlmostEqual(costs["nominal_reservation_gpu_hours"], 792 / 3600)
        self.assertFalse(
            summarize_costs([], count=3, p=2, reserve_fraction=0.2)["known"]
        )
        costs = summarize_costs(
            [{"job_seconds": 100, "launcher_extra_seconds": None}],
            count=3,
            p=2,
            reserve_fraction=0.2,
        )

        self.assertIsNone(costs["nominal_reservation_gpu_hours"])

    def proof(self):
        identity = {"pid": 1, "gpu_uuid": "GPU-one", "model_load_count": 1}
        records = []

        for kind, width in [
            ("chunk_batch", 1),
            ("chunk_batch", 2),
            ("longest_merge", 1),
        ]:
            stage = "merge" if kind == "longest_merge" else "chunk"
            payload = 32000 if stage == "merge" else 2048
            events = []
            for _ in range(width):
                events.extend(
                    [
                        dict(event="request_prepared", batch_width=width),
                        dict(
                            event="gpu_execution_finished",
                            peak_allocated_bytes=100,
                            peak_reserved_bytes=200,
                        ),
                    ]
                )

            records.append(
                dict(
                    kind=kind,
                    width=width,
                    events=events,
                    measurements=[
                        dict(
                            stage=stage,
                            input_tokens=payload + (57 if stage == "merge" else 50),
                            generated_tokens=256,
                        )
                        for _ in range(width)
                    ],
                )
            )

        row = dict(
            task={"host": "worker", "pid": 1},
            model_identity=identity,
            records=records,
            formatter={"wrapper_tokens": {"chunk": 50, "merge": 57}},
        )

        return dict(
            widths=[1, 2],
            workers=[row],
            worker_pool={
                "replicas": [{"task": {"host": "worker"}, "model_identity": identity}]
            },
        )

    def test_capacity_requires_every_width_full_length_and_same_model(self):
        proof = self.proof()

        self.assertTrue(validate_capacity(proof, self.config))
        bad = deepcopy(proof)
        bad["workers"][0]["records"][1]["measurements"][0]["generated_tokens"] = 10

        with self.assertRaises(ValueError):
            validate_capacity(bad, self.config)

        bad = deepcopy(proof)
        bad["workers"][0]["records"].pop()

        with self.assertRaises(ValueError):
            validate_capacity(bad, self.config)

        bad = deepcopy(proof)
        bad["workers"][0]["model_identity"]["pid"] = 2

        with self.assertRaises(ValueError):
            validate_capacity(bad, self.config)

        bad = deepcopy(proof)
        bad["widths"] = [2]

        with self.assertRaises(ValueError):
            validate_capacity(bad, self.config)
