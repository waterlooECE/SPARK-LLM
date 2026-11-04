from copy import deepcopy
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

from spark_llm_summarization.artifacts import (
    file_sha256,
    json_bytes,
    read_json,
    write_json,
)
from spark_llm_summarization.config import load_config
from spark_llm_summarization.experiments.gpu_identity import (
    review_campaign_gpu_identity,
    review_gpu_identity,
)


ROOT = Path(__file__).resolve().parents[2]


class GpuIdentityTests(unittest.TestCase):
    def setUp(self):
        self.temporary = TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.config = load_config(ROOT / "configs/default.toml")
        self.config["spark"]["expected_hosts"] = ["worker1", "worker2", "worker3"]
        self.config["batching"]["chunk_width"] = 2
        self.proof = self.save_record("proof", capacity=True)

    def worker_pool(self, hosts):
        allocation, replicas = [], []

        for index, host in enumerate(hosts, 1):
            gpu_uuid = f"GPU-00000000-0000-0000-0000-{int(host[-1]):012d}"
            task = dict(host=host, pid=index, gpu_addresses=[gpu_uuid])
            identity = dict(host=host, gpu_uuid=gpu_uuid, pid=index, model_load_count=1)
            allocation.append(
                dict(task=task, environment=dict(host=host, gpu_uuid=gpu_uuid))
            )
            replicas.append(dict(task=task, model_identity=identity))

        return dict(allocation=allocation, replicas=replicas)

    def capacity_proof(self, config, pool, *, version=2):
        workers = []

        for replica in pool["replicas"]:
            records = []
            shapes = [
                ("chunk_batch", [2048]),
                ("chunk_batch", [2048, 2048]),
                ("padded_chunk_batch", [2048, 1024]),
                ("longest_merge", [32000]),
            ]

            if version == 1:
                shapes = [shape for shape in shapes if shape[0] != "padded_chunk_batch"]

            for kind, lengths in shapes:
                stage = "merge" if kind == "longest_merge" else "chunk"
                wrapper = 57 if stage == "merge" else 50
                events, measurements = [], []

                for length in lengths:
                    events.extend(
                        [
                            dict(
                                event="request_prepared",
                                batch_width=len(lengths),
                                stage=stage,
                                input_tokens=length + wrapper,
                                payload_input_tokens=length,
                                padding_tokens=max(lengths) - length,
                            ),
                            dict(
                                event="gpu_execution_finished",
                                peak_allocated_bytes=100,
                                peak_reserved_bytes=200,
                            ),
                        ]
                    )
                    measurements.append(
                        dict(
                            stage=stage,
                            input_tokens=length + wrapper,
                            generated_tokens=config["generation"]["max_new_tokens"],
                        )
                    )

                records.append(
                    dict(
                        kind=kind,
                        width=len(lengths),
                        payload_source_tokens=lengths,
                        events=events,
                        measurements=measurements,
                    )
                )

            workers.append(
                dict(
                    **replica,
                    records=records,
                    formatter=dict(wrapper_tokens=dict(chunk=50, merge=57)),
                )
            )

        return dict(
            success=True,
            kind="synthetic_maximum_capacity",
            format_version=version,
            widths=[1, 2],
            worker_pool=pool,
            workers=workers,
        )

    def save_record(self, name, *, hosts=None, config=None, capacity=False, version=2):
        hosts = hosts or ["worker1", "worker2", "worker3"]
        config = deepcopy(config or self.config)
        config["execution"]["gpu_workers"] = len(hosts)
        directory = self.root / name
        source = directory / "source/src/example.py"
        source.parent.mkdir(parents=True)
        source.write_text("VALUE = 1\n")
        write_json(
            directory / "source-hashes.json", {"src/example.py": file_sha256(source)}
        )
        write_json(directory / "resolved-config.json", config)
        pool = self.worker_pool(hosts)

        if capacity:
            write_json(
                directory / "capacity.json",
                self.capacity_proof(config, pool, version=version),
            )
        else:
            write_json(directory / "worker-pool.json", pool)

        return directory

    def edit_json(self, directory, filename, update):
        path = directory / filename
        value = read_json(path)
        update(value)
        path.write_text(json.dumps(value))

    def save_campaign(self, *, completed=4):
        campaign = self.root / "campaign"
        source = campaign / "source/src/example.py"
        source.parent.mkdir(parents=True)
        source.write_text("VALUE = 1\n")
        (campaign / "conditions").mkdir()
        manifest = campaign / "manifest.json"
        write_json(manifest, dict(documents=[]))
        files = {
            "source/src/example.py": file_sha256(source),
            "manifest.json": file_sha256(manifest),
        }
        conditions, order, pairs = [], [], []

        for stage in ("baseline", "confirmation"):
            identifiers = []

            for policy, suffix in (("equal_count", "a"), ("token_balanced", "b")):
                identifier = stage + "-" + suffix
                config = deepcopy(self.config)
                config["execution"]["partition_policy"] = policy
                config_path = campaign / "conditions" / (identifier + ".json")
                write_json(config_path, config)
                relative = str(config_path.relative_to(campaign))
                files[relative] = file_sha256(config_path)
                conditions.append(
                    dict(
                        id=identifier,
                        config=relative,
                        manifest="manifest.json",
                        manifest_sha256=files["manifest.json"],
                        partitions=12,
                        pair_key=stage,
                    )
                )
                run_id = "r001-" + identifier
                identifiers.append(run_id)
                order.append(
                    dict(
                        run_id=run_id,
                        condition_id=identifier,
                        repetition=1,
                        stage=stage,
                        order_index=len(order),
                    )
                )

                if len(order) <= completed:
                    result = self.save_record(
                        f"campaign/attempts/{run_id}/attempt-0001/result", config=config
                    )
                    write_json(result.parent / "status.json", dict(success=True))
                    write_json(result / "analysis-complete.json", dict(success=True))
                    write_json(
                        result / "accepted.json",
                        dict(
                            success=True,
                            mode="benchmark",
                            manifest_sha256=files["manifest.json"],
                        ),
                    )

            pairs.append(identifiers)

        plan = dict(
            campaign_id="a" * 20,
            purpose="benchmark",
            conditions=conditions,
            order=order,
            files=files,
            stage_order=["baseline", "confirmation"],
        )
        (campaign / "plan.json").write_bytes(json_bytes(plan))
        (campaign / "plan.sha256").write_text(file_sha256(campaign / "plan.json"))
        requirements = self.root / "requirements.json"
        write_json(
            requirements,
            dict(
                format_version=1,
                name="gpu-partners",
                campaign_id=plan["campaign_id"],
                policy="identical_summary_text",
                comparisons=pairs,
            ),
        )

        return campaign, requirements, plan

    def test_proven_one_and_two_gpu_subsets_and_matched_pools_pass(self):
        one = self.save_record("one", hosts=["worker2"])
        two = self.save_record("two", hosts=["worker2", "worker3"])
        three = self.save_record("three")

        report = review_gpu_identity(
            [one, two, three], [self.proof], matched_pairs=[(one, two), (two, three)]
        )

        self.assertTrue(report["success"])
        self.assertTrue(report["physical_identity_success"])
        self.assertTrue(report["capacity_compatibility_success"])
        self.assertEqual(
            [pair["relationship"] for pair in report["matched_pairs"]],
            ["proven_subset"] * 2,
        )
        self.assertEqual(len(report["runs"][0]["input_sha256"]), 3)

    def test_host_uuid_swaps_fail_even_when_uuid_set_is_unchanged(self):
        run = self.save_record("swapped")

        def swap(pool):
            for field, identity_field in [
                ("allocation", "environment"),
                ("replicas", "model_identity"),
            ]:
                first, second = pool[field][:2]
                first_uuid = first[identity_field]["gpu_uuid"]
                second_uuid = second[identity_field]["gpu_uuid"]
                first[identity_field]["gpu_uuid"] = second_uuid
                second[identity_field]["gpu_uuid"] = first_uuid
                first["task"]["gpu_addresses"] = [second_uuid]
                second["task"]["gpu_addresses"] = [first_uuid]

        self.edit_json(run, "worker-pool.json", swap)
        report = review_gpu_identity([run], [self.proof])

        self.assertFalse(report["success"])
        self.assertEqual(report["runs"][0]["unproven_hosts"], ["worker1", "worker2"])
        self.assertEqual(report["runs"][0]["status"], "mismatch")
        self.assertFalse(report["physical_identity_success"])
        self.assertFalse(report["capacity_compatibility_success"])

    def test_missing_host_missing_uuid_invalid_uuid_and_duplicates_cannot_pass(self):
        changes = {
            "host": lambda pool: pool["allocation"][0]["task"].pop("host"),
            "missing_uuid": lambda pool: pool["replicas"][0]["model_identity"].pop(
                "gpu_uuid"
            ),
            "invalid_uuid": lambda pool: pool["allocation"][0]["environment"].update(
                gpu_uuid="GPU-not-a-uuid"
            ),
            "duplicate_uuid": lambda pool: pool["allocation"][1]["environment"].update(
                gpu_uuid=pool["allocation"][0]["environment"]["gpu_uuid"]
            ),
        }

        for name, update in changes.items():
            with self.subTest(name=name):
                run = self.save_record(name)
                self.edit_json(run, "worker-pool.json", update)

                report = review_gpu_identity([run], [self.proof])

                self.assertFalse(report["success"])
                self.assertIn(
                    report["runs"][0]["status"], ("missing_data", "invalid_data")
                )

    def test_incompatible_controls_and_changed_source_are_reported_separately(self):
        changed = deepcopy(self.config)
        changed["chunking"]["max_source_tokens"] = 4096
        run = self.save_record("different-config", config=changed)

        report = review_gpu_identity([run], [self.proof])

        self.assertFalse(report["success"])
        comparison = report["runs"][0]["proof_comparisons"][0]
        self.assertTrue(report["physical_identity_success"])
        self.assertFalse(report["capacity_compatibility_success"])
        self.assertEqual(len(comparison["identity_matching_hosts"]), 3)
        self.assertIn("Different chunking controls", comparison["errors"])

        run = self.save_record("different-source")
        source = run / "source/src/example.py"
        source.write_text("VALUE = 2\n")
        self.edit_json(
            run,
            "source-hashes.json",
            lambda hashes: hashes.update({"src/example.py": file_sha256(source)}),
        )
        report = review_gpu_identity([run], [self.proof])

        self.assertFalse(report["success"])
        self.assertIn(
            "Different verified package/lockfile source identity",
            report["runs"][0]["proof_comparisons"][0]["errors"],
        )
        self.assertTrue(report["physical_identity_success"])
        self.assertFalse(report["capacity_compatibility_success"])

    def test_missing_or_tampered_source_and_incomplete_proof_cannot_pass(self):
        run = self.save_record("run")
        (run / "source/src/example.py").write_text("tampered\n")

        report = review_gpu_identity([run], [self.proof])

        self.assertFalse(report["success"])
        self.assertEqual(report["runs"][0]["status"], "invalid_data")

        (run / "source-hashes.json").unlink()
        report = review_gpu_identity([run], [self.proof])

        self.assertEqual(report["runs"][0]["status"], "missing_data")

        self.edit_json(
            self.proof,
            "capacity.json",
            lambda proof: proof["workers"][0]["records"].pop(),
        )
        report = review_gpu_identity([run], [self.proof])

        self.assertEqual(report["capacity_proofs"][0]["status"], "invalid_data")

    def test_v1_uniform_proof_is_retained_but_cannot_certify_padded_batches(self):
        legacy = self.save_record("legacy", capacity=True, version=1)
        scalar = deepcopy(self.config)
        scalar["batching"]["chunk_width"] = 1
        scalar_run = self.save_record("scalar", config=scalar)
        wider_run = self.save_record("wider")

        report = review_gpu_identity([scalar_run, wider_run], [legacy])

        self.assertEqual(report["capacity_proofs"][0]["status"], "passed")
        self.assertEqual(report["runs"][0]["status"], "passed")
        self.assertEqual(report["runs"][1]["status"], "unproven")

    def test_matched_pools_must_be_identical_or_nested(self):
        one = self.save_record("one", hosts=["worker1"])
        two = self.save_record("two", hosts=["worker2", "worker3"])

        report = review_gpu_identity([], [self.proof], matched_pairs=[(one, two)])

        self.assertTrue(all(run["status"] == "passed" for run in report["runs"]))
        self.assertEqual(report["matched_pairs"][0]["status"], "mismatch")
        self.assertFalse(report["success"])

    def test_multiple_proofs_cover_only_workers_and_widths_actually_tested(self):
        first = self.save_record("proof-first", hosts=["worker1"], capacity=True)
        remaining = self.save_record(
            "proof-remaining", hosts=["worker2", "worker3"], capacity=True
        )
        run = self.save_record("run")

        report = review_gpu_identity([run], [first, remaining])

        self.assertTrue(report["success"])
        self.assertEqual(len(report["runs"][0]["capacity_proven_hosts"]), 3)

        report = review_gpu_identity([run], [remaining])

        self.assertFalse(report["success"])
        self.assertEqual(report["runs"][0]["unproven_hosts"], ["worker1"])

        wider = deepcopy(self.config)
        wider["batching"]["chunk_width"] = 4
        wider_run = self.save_record("wider", config=wider)
        report = review_gpu_identity([wider_run], [self.proof])

        self.assertFalse(report["success"])
        self.assertIn(
            "Requested tensor width was not tested by this proof",
            report["runs"][0]["proof_comparisons"][0]["errors"],
        )

    def test_prelaunch_checks_saved_snapshot_and_cli_publishes_failure_without_overwrite(
        self,
    ):
        run = self.save_record("run")
        prelaunch = (run / "resolved-config.json", run / "worker-pool.json", run)

        report = review_gpu_identity([], [self.proof], prelaunch=prelaunch)

        self.assertTrue(report["success"])
        self.assertEqual(report["prelaunch"]["scope"], "saved_prelaunch_snapshot")

        self.edit_json(
            run,
            "worker-pool.json",
            lambda pool: pool["allocation"][0]["environment"].pop("gpu_uuid"),
        )
        output = self.root / "review.json"
        command = [
            sys.executable,
            str(ROOT / "scripts/check_gpu_identity.py"),
            "--run",
            str(run),
            "--capacity-proof",
            str(self.proof),
            "--output",
            str(output),
        ]
        result = subprocess.run(command, capture_output=True, text=True)

        self.assertEqual(result.returncode, 1)
        self.assertFalse(read_json(output)["success"])
        digest = file_sha256(output)
        subprocess.run(command, capture_output=True, text=True)

        self.assertEqual(file_sha256(output), digest)

    def test_campaign_mode_resolves_all_stages_without_trace_or_quality_analysis(self):
        campaign, requirements, _ = self.save_campaign()
        inputs = {
            str(path): file_sha256(path)
            for path in campaign.rglob("*")
            if path.is_file()
        }

        report = review_campaign_gpu_identity(campaign, requirements, [self.proof])

        self.assertTrue(report["success"])
        self.assertTrue(report["coverage_complete"])
        self.assertEqual(report["campaign"]["planned_runs"], 4)
        self.assertEqual(report["campaign"]["available_runs"], 4)
        self.assertEqual(len(report["campaign"]["available_pairs"]), 2)
        for name, checksum in inputs.items():
            self.assertEqual(file_sha256(name), checksum)

    def test_campaign_pending_partners_do_not_turn_available_identity_match_into_complete_pass(
        self,
    ):
        campaign, requirements, _ = self.save_campaign(completed=3)

        report = review_campaign_gpu_identity(campaign, requirements, [self.proof])

        self.assertFalse(report["success"])
        self.assertFalse(report["coverage_complete"])
        self.assertTrue(report["physical_identity_success"])
        self.assertTrue(report["capacity_compatibility_success"])
        self.assertEqual(report["campaign"]["available_runs"], 3)
        self.assertEqual(report["campaign"]["missing_runs"], 1)
        self.assertEqual(report["campaign"]["available_pair_count"], 1)
        self.assertEqual(report["campaign"]["missing_pair_count"], 1)
        self.assertEqual(len(report["campaign"]["available_pairs"]), 1)
        self.assertEqual(
            report["campaign"]["missing_pairs"],
            [["r001-confirmation-a", "r001-confirmation-b"]],
        )

        output = self.root / "campaign-review.json"
        result = subprocess.run(
            [
                sys.executable,
                str(ROOT / "scripts/check_gpu_identity.py"),
                "--campaign",
                str(campaign),
                "--requirements",
                str(requirements),
                "--capacity-proof",
                str(self.proof),
                "--output",
                str(output),
            ],
            capture_output=True,
            text=True,
        )

        self.assertEqual(result.returncode, 1)
        self.assertIn("Available accepted runs: 3/4", result.stdout)
        self.assertFalse(read_json(output)["success"])

    def test_campaign_missing_acceptance_and_changed_resolved_controls_are_invalid(
        self,
    ):
        campaign, requirements, plan = self.save_campaign()
        first = (
            campaign / "attempts" / plan["order"][0]["run_id"] / "attempt-0001/result"
        )
        second = (
            campaign / "attempts" / plan["order"][1]["run_id"] / "attempt-0001/result"
        )
        (first / "accepted.json").unlink()
        self.edit_json(
            second,
            "resolved-config.json",
            lambda config: config["execution"].update(cpu_threads=2),
        )

        report = review_campaign_gpu_identity(campaign, requirements, [self.proof])

        self.assertFalse(report["success"])
        self.assertEqual(report["campaign"]["available_runs"], 2)
        invalid = [
            run for run in report["campaign"]["run_states"] if run["state"] == "invalid"
        ]
        self.assertEqual(len(invalid), 2)
        self.assertTrue(any("configuration differs" in run["error"] for run in invalid))

    def test_campaign_review_rejects_running_copy_and_empty_evidence_cannot_pass(self):
        campaign, requirements, _ = self.save_campaign(completed=0)

        report = review_campaign_gpu_identity(campaign, requirements, [self.proof])

        self.assertFalse(report["success"])
        self.assertFalse(report["physical_identity_success"])
        self.assertEqual(report["campaign"]["available_runs"], 0)
        self.assertEqual(len(report["campaign"]["missing_pairs"]), 2)

        write_json(campaign / "status.json", dict(state="running"))

        with self.assertRaisesRegex(ValueError, "stopped local copy"):
            review_campaign_gpu_identity(campaign, requirements, [self.proof])


if __name__ == "__main__":
    unittest.main()
