from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from spark_llm_summarization.experiments.calibration import (
    budget_key,
    calibration_report,
    summarize_costs,
    validate_capacity,
    software_signature,
)
from spark_llm_summarization.artifacts import write_json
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

    def test_scalar_capacity_requires_complete_records_for_its_declared_width(self):
        proof = self.proof()
        proof["widths"] = [1]
        proof["workers"][0]["records"] = [
            record for record in proof["workers"][0]["records"]
            if record["width"] == 1
        ]

        self.assertTrue(validate_capacity(proof, self.config))

        missing_merge = deepcopy(proof)
        missing_merge["workers"][0]["records"].pop()

        with self.assertRaisesRegex(ValueError, "records incomplete"):
            validate_capacity(missing_merge, self.config)

        untested_width = deepcopy(proof)
        untested_width["widths"] = [1, 2]

        with self.assertRaisesRegex(ValueError, "records incomplete"):
            validate_capacity(untested_width, self.config)

    def padded_proof(self, *, widths=(1, 2), version=2):
        proof = self.proof()
        proof["format_version"] = version
        proof["widths"] = list(widths)
        records = proof["workers"][0]["records"]
        padded = deepcopy(records[1])
        padded["kind"] = "padded_chunk_batch"
        padded["measurements"][1]["input_tokens"] = 1024 + 50
        records.append(padded)

        for record in records:
            requests = [
                event
                for event in record["events"]
                if event["event"] == "request_prepared"
            ]
            lengths = [item["input_tokens"] for item in record["measurements"]]
            wrapper = 57 if record["kind"] == "longest_merge" else 50
            record["payload_source_tokens"] = [length - wrapper for length in lengths]

            for request, measurement in zip(requests, record["measurements"]):
                request.update(
                    stage=measurement["stage"],
                    input_tokens=measurement["input_tokens"],
                    payload_input_tokens=measurement["input_tokens"] - wrapper,
                    padding_tokens=max(lengths) - measurement["input_tokens"],
                )

        full = next(
            record
            for record in records
            if record["kind"] == "chunk_batch" and record["width"] == 2
        )
        padded = next(
            record for record in records if record["kind"] == "padded_chunk_batch"
        )
        for width in widths[2:]:
            for template in (full, padded):
                record = deepcopy(template)
                record["width"] = width
                record["payload_source_tokens"] = [template["payload_source_tokens"][0]] + [
                    template["payload_source_tokens"][1]
                ] * (width - 1)
                record["measurements"] = [deepcopy(template["measurements"][0])] + [
                    deepcopy(template["measurements"][1]) for _ in range(width - 1)
                ]
                record["events"] = deepcopy(template["events"][:2])
                for _ in range(width - 1):
                    record["events"].extend(deepcopy(template["events"][2:4]))
                for event in record["events"]:
                    if event["event"] == "request_prepared":
                        event["batch_width"] = width
                records.append(record)

        return proof

    def test_new_capacity_proof_requires_padded_batch_coverage(self):
        proof = self.padded_proof()

        self.assertTrue(validate_capacity(proof, self.config))
        proof["workers"][0]["records"].pop()

        with self.assertRaisesRegex(ValueError, "records incomplete"):
            validate_capacity(proof, self.config)

    def test_wide_capacity_requires_every_row_padding_and_output_limit(self):
        proof = self.padded_proof(widths=(1, 2, 4, 6, 8, 16))

        self.assertTrue(validate_capacity(proof, self.config))
        for fault in ("row", "padding", "output"):
            invalid = deepcopy(proof)
            record = invalid["workers"][0]["records"][-1]
            if fault == "row":
                record["measurements"].pop()
            elif fault == "padding":
                record["events"][-2]["padding_tokens"] = 0
            else:
                record["measurements"][-1]["generated_tokens"] = 255

            with self.subTest(fault=fault), self.assertRaises(ValueError):
                validate_capacity(invalid, self.config)

    def test_width_twelve_requires_version_three_and_complete_padding_evidence(self):
        proof = self.padded_proof(widths=(1, 2, 4, 6, 8, 12, 16), version=3)

        self.assertTrue(validate_capacity(proof, self.config))

        for version in (1, 2):
            invalid = deepcopy(proof)
            invalid["format_version"] = version

            with self.subTest(version=version):
                with self.assertRaisesRegex(ValueError, "must be a prefix"):
                    validate_capacity(invalid, self.config)

        for fault in ("missing_case", "payload", "padding", "output"):
            invalid = deepcopy(proof)
            records = invalid["workers"][0]["records"]
            record = next(
                item for item in records
                if item["kind"] == "padded_chunk_batch" and item["width"] == 12
            )
            if fault == "missing_case":
                records.remove(record)
            elif fault == "payload":
                record["payload_source_tokens"][1] = 2048
            elif fault == "padding":
                record["events"][-2]["padding_tokens"] = 0
            else:
                record["measurements"][-1]["generated_tokens"] = 255

            with self.subTest(fault=fault), self.assertRaises(ValueError):
                validate_capacity(invalid, self.config)

    def test_new_capacity_proof_rejects_missing_padding_and_short_outputs(self):
        for field, value, message in (
            ("padding_tokens", 0, "request/padding"),
            ("input_tokens", 2098, "request/padding"),
        ):
            with self.subTest(field=field):
                proof = self.padded_proof()
                proof["workers"][0]["records"][-1]["events"][2][field] = value

                with self.assertRaisesRegex(ValueError, message):
                    validate_capacity(proof, self.config)

        proof = self.padded_proof()
        proof["workers"][0]["records"][-1]["measurements"][1]["generated_tokens"] = 12

        with self.assertRaisesRegex(ValueError, "maximum input/output"):
            validate_capacity(proof, self.config)

    def test_version_four_requires_complete_width_fifteen_and_sixteen_evidence(self):
        proof = self.padded_proof(widths=(1, 2, 4, 6, 8, 12, 15, 16), version=4)

        self.assertTrue(validate_capacity(proof, self.config))

        for version in (1, 2, 3):
            invalid = deepcopy(proof)
            invalid["format_version"] = version

            with self.subTest(version=version):
                with self.assertRaisesRegex(ValueError, "must be a prefix"):
                    validate_capacity(invalid, self.config)

        for width in (15, 16):
            for kind in ("chunk_batch", "padded_chunk_batch"):
                for fault in ("missing_case", "padding", "output"):
                    invalid = deepcopy(proof)
                    records = invalid["workers"][0]["records"]
                    record = next(
                        item for item in records
                        if item["kind"] == kind and item["width"] == width
                    )
                    if fault == "missing_case":
                        records.remove(record)
                    elif fault == "padding":
                        record["events"][-2]["padding_tokens"] = (
                            1 if kind == "chunk_batch" else 0
                        )
                    else:
                        record["measurements"][-1]["generated_tokens"] = 255

                    with self.subTest(width=width, kind=kind, fault=fault):
                        with self.assertRaises(ValueError):
                            validate_capacity(invalid, self.config)

    def test_capacity_rejects_unknown_proof_version(self):
        from spark_llm_summarization.experiments.capacity import CAPACITY_PROOF_VERSION

        proof = self.proof()
        proof["format_version"] = CAPACITY_PROOF_VERSION + 1

        with self.assertRaisesRegex(ValueError, "Unsupported capacity proof"):
            validate_capacity(proof, self.config)

    def test_version_five_requires_full_padded_wider_batches_and_output_cap(self):
        proof = self.padded_proof(
            widths=(1, 2, 4, 6, 8, 12, 15, 16, 24, 32), version=5
        )
        self.assertTrue(validate_capacity(proof, self.config))

        for width in (24, 32):
            for fault in ("missing_case", "output"):
                invalid = deepcopy(proof)
                records = invalid["workers"][0]["records"]
                padded = next(
                    record for record in records
                    if record["kind"] == "padded_chunk_batch"
                    and record["width"] == width
                )
                if fault == "missing_case":
                    records.remove(padded)
                else:
                    padded["measurements"][-1]["generated_tokens"] = 255

                with self.subTest(width=width, fault=fault):
                    with self.assertRaises(ValueError):
                        validate_capacity(invalid, self.config)

        invalid = deepcopy(proof)
        invalid["format_version"] = 4
        with self.assertRaisesRegex(ValueError, "must be a prefix"):
            validate_capacity(invalid, self.config)

    def capacity_coverage(self, proof, *, width):
        """Compare a fixture proof with one frozen campaign's requested width."""
        config = deepcopy(self.config)
        config["spark"]["expected_hosts"] = ["worker"]
        config["batching"]["chunk_width"] = width
        condition = dict(
            id="batched",
            config="config.json",
            manifest="manifest.json",
            manifest_sha256="manifest",
            gpu_workers=1,
        )
        plan = dict(
            files={"source/src/example.py": "same"},
            conditions=[condition],
            order=[dict(condition_id="batched")],
        )

        with TemporaryDirectory() as temporary:
            directory = Path(temporary)
            proof = deepcopy(proof)
            proof.update(success=True, kind="synthetic_maximum_capacity")
            write_json(directory / "config.json", config)
            write_json(directory / "manifest.json", {})
            write_json(directory / "resolved-config.json", config)
            write_json(directory / "capacity.json", proof)

            with (
                patch(
                    "spark_llm_summarization.experiments.calibration.load_campaign",
                    return_value=plan,
                ),
                patch(
                    "spark_llm_summarization.experiments.calibration.saved_software",
                    return_value={"src/example.py": "same"},
                ),
            ):
                report = calibration_report(
                    [], campaign=directory, capacity_proofs=[directory]
                )

        return report["capacity_coverage"][0]

    def test_uniform_only_proofs_leave_batched_campaign_capacity_uncovered(self):
        for version in (1, 2, 3, 4):
            proof = self.proof() if version == 1 else self.padded_proof(version=version)
            coverage = self.capacity_coverage(proof, width=2)
            padded = version >= 2

            with self.subTest(version=version):
                self.assertEqual(coverage["uniform_capacity_proven_hosts"], ["worker"])
                self.assertEqual(
                    coverage["capacity_proven_hosts"], ["worker"] if padded else []
                )
                self.assertEqual(
                    coverage["missing_configured_hosts"], [] if padded else ["worker"]
                )

    def test_retained_width_sixteen_proof_does_not_imply_width_twelve_coverage(self):
        retained = self.padded_proof(widths=(1, 2, 4, 6, 8, 16), version=2)
        current = self.padded_proof(widths=(1, 2, 4, 6, 8, 12, 16), version=3)

        missing = self.capacity_coverage(retained, width=12)
        covered = self.capacity_coverage(current, width=12)

        self.assertEqual(missing["capacity_proven_hosts"], [])
        self.assertEqual(missing["missing_padded_batch_hosts"], ["worker"])
        self.assertEqual(covered["capacity_proven_hosts"], ["worker"])
        self.assertEqual(covered["missing_padded_batch_hosts"], [])

    def test_version_three_width_sixteen_does_not_imply_width_fifteen_coverage(self):
        retained = self.padded_proof(widths=(1, 2, 4, 6, 8, 12, 16), version=3)
        current = self.padded_proof(widths=(1, 2, 4, 6, 8, 12, 15, 16), version=4)

        missing = self.capacity_coverage(retained, width=15)
        covered = self.capacity_coverage(current, width=15)
        extra_width = self.capacity_coverage(current, width=16)

        self.assertEqual(missing["capacity_proven_hosts"], [])
        self.assertEqual(missing["missing_padded_batch_hosts"], ["worker"])
        self.assertEqual(covered["capacity_proven_hosts"], ["worker"])
        self.assertEqual(covered["missing_padded_batch_hosts"], [])
        self.assertEqual(extra_width["capacity_proven_hosts"], ["worker"])

    def test_width_sixteen_proof_does_not_admit_wider_campaigns(self):
        retained = self.padded_proof(widths=(1, 2, 4, 6, 8, 12, 15, 16), version=4)
        current = self.padded_proof(
            widths=(1, 2, 4, 6, 8, 12, 15, 16, 24, 32), version=5
        )

        for width in (24, 32):
            missing = self.capacity_coverage(retained, width=width)
            covered = self.capacity_coverage(current, width=width)

            with self.subTest(width=width):
                self.assertEqual(missing["capacity_proven_hosts"], [])
                self.assertEqual(covered["capacity_proven_hosts"], ["worker"])
