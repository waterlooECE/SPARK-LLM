from collections import Counter
from copy import deepcopy
from dataclasses import replace
from pathlib import Path
import io
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from unittest.mock import Mock, patch

from spark_llm_summarization.config import load_config
from spark_llm_summarization.summarization.merge import build_merge_plan
from spark_llm_summarization.models import (
    ChunkSummary,
    DocumentSummary,
    InferenceMeasurement,
    PartitionAssignment,
    TokenizedDocument,
)
from spark_llm_summarization.partitioning import (
    assign_equal_count,
    assign_token_balanced,
    partition_token_totals,
    validate_assignments,
)
from spark_llm_summarization.partitioning.planning import plan_assignments
from spark_llm_summarization.execution.pipeline import run_pipeline
from spark_llm_summarization.execution.documents import validate_partition_results
from spark_llm_summarization.execution.spark import (
    PartitionExecution,
    partition_memberships,
)
from spark_llm_summarization.summarization.workflow import DocumentExecution


ROOT = Path(__file__).resolve().parents[2]


def documents(lengths):
    return tuple(
        TokenizedDocument(f"doc-{i:03d}", (20,) * length)
        for i, length in enumerate(lengths)
    )


class PlacementTests(unittest.TestCase):
    def test_equal_count_is_seeded_balanced_and_length_independent(self):
        source = documents(range(1, 21))
        first = assign_equal_count(source, partition_count=6, seed=42)

        self.assertEqual(
            first, assign_equal_count(source[::-1], partition_count=6, seed=42)
        )
        changed = tuple(
            replace(d, token_ids=(30,) * (1000 - i)) for i, d in enumerate(source)
        )
        other = assign_equal_count(changed, partition_count=6, seed=42)

        self.assertEqual(
            [(r.document_id, r.partition_id) for r in first],
            [(r.document_id, r.partition_id) for r in other],
        )
        counts = Counter(r.partition_id for r in first)

        self.assertLessEqual(max(counts.values()) - min(counts.values()), 1)
        self.assertNotEqual(
            first, assign_equal_count(source, partition_count=6, seed=43)
        )

    def test_token_balancing_uses_longest_first_and_stable_ties(self):
        source = documents((8, 7, 6, 5))
        result = assign_token_balanced(source, partition_count=2)

        self.assertEqual([r.partition_id for r in result], [0, 1, 1, 0])
        self.assertEqual(partition_token_totals(result, partition_count=2), (13, 13))
        self.assertEqual(result, assign_token_balanced(source[::-1], partition_count=2))
        tied = assign_token_balanced(documents((5, 5, 5, 5)), partition_count=2)

        self.assertEqual([r.partition_id for r in tied], [0, 1, 0, 1])

    def test_more_partitions_than_documents_preserves_empty_partitions(self):
        source = documents((3, 4))
        for assignments in (
            assign_equal_count(source, partition_count=5, seed=42),
            assign_token_balanced(source, partition_count=5),
        ):
            groups = partition_memberships(source, assignments, partition_count=5)

            self.assertEqual(len(groups), 5)
            self.assertEqual(sum(not value for value in groups.values()), 3)
            self.assertEqual(sum(map(len, groups.values())), 2)

        self.assertEqual(assign_token_balanced([], partition_count=3), ())

    def test_invalid_or_incomplete_assignments_are_rejected(self):
        source = documents((1, 2, 3))
        correct = assign_token_balanced(source, partition_count=2)

        for invalid in (
            correct[:2],
            (correct[0], correct[0], correct[2]),
            (replace(correct[0], partition_id=2), *correct[1:]),
            (replace(correct[0], source_token_count=999), *correct[1:]),
        ):
            with self.assertRaises(ValueError):
                validate_assignments(source, invalid, partition_count=2)

        for count in (0, -1, True, 1.5):
            with self.assertRaises(ValueError):
                assign_token_balanced(source, partition_count=count)

        with self.assertRaises(ValueError):
            assign_equal_count([source[0], source[0]], partition_count=2, seed=42)

    def test_both_policies_process_documents_in_common_manifest_order(self):
        source = documents((3, 7, 2, 8, 4))
        for assignments in (
            assign_equal_count(source, partition_count=2, seed=42),
            assign_token_balanced(source, partition_count=2),
        ):
            groups = partition_memberships(source, assignments, partition_count=2)
            positions = {d.document_id: i for i, d in enumerate(source)}

            self.assertTrue(
                all(
                    list(group) == sorted(group, key=positions.get)
                    for group in groups.values()
                )
            )

    def test_saved_assignments_replay_with_fixed_k_when_gpu_count_changes(self):
        config = load_config(ROOT / "configs/development-two-gpu.toml")
        source = documents((2, 7, 5, 8, 1))
        for policy in ("equal_count", "token_balanced"):
            config["execution"]["partition_policy"] = policy
            first, artifact = plan_assignments(source, config)
            changed = deepcopy(config)
            changed["execution"]["gpu_workers"] = 1
            replayed, saved = plan_assignments(source, changed, saved=artifact)

            self.assertEqual(first, replayed)
            self.assertEqual(saved, artifact)
            changed["execution"]["partitions"] += 1

            with self.assertRaises(ValueError):
                plan_assignments(source, changed, saved=artifact)


class AcceptanceTests(unittest.TestCase):
    def setUp(self):
        self.docs = documents((1, 1))
        self.assignments = tuple(
            PartitionAssignment(d.document_id, i + 1, 1)
            for i, d in enumerate(self.docs)
        )
        self.plans = {
            d.document_id: build_merge_plan(d.document_id, 1, fan_in=124)
            for d in self.docs
        }
        self.identity = {
            "host": "worker",
            "pid": 12,
            "gpu_uuid": "GPU-example",
            "model_instance_id": "persistent",
            "model_load_count": 1,
            "model_load_seconds": 1.0,
        }
        self.pool = {
            "replicas": [{"task": {"host": "worker"}, "model_identity": self.identity}]
        }
        self.results = []

        for partition in range(3):
            doc = self.docs[partition - 1] if partition else None
            task = {
                "host": "worker",
                "pid": 12,
                "gpu_addresses": ("GPU-example",),
                "partition_id": partition,
                "attempt_number": 0,
            }
            execution = (
                DocumentExecution(
                    DocumentSummary(doc.document_id, "summary"),
                    self.plans[doc.document_id],
                    (ChunkSummary(doc.document_id, 0, "chunk", (20,)),),
                )
                if doc
                else None
            )
            self.results.append(
                PartitionExecution(
                    partition,
                    task,
                    (doc.document_id,) if doc else (),
                    (execution,) if doc else (),
                    self.identity if doc else None,
                    (InferenceMeasurement("chunk", 1, 1, 0.1),) if doc else (),
                    1,
                    2,
                )
            )

    def validate(self, rows):
        validate_partition_results(
            rows,
            self.docs,
            self.assignments,
            self.plans,
            partition_count=3,
            pool=self.pool,
        )

    def test_exact_membership_and_all_calls_are_accepted(self):
        self.validate(self.results)

    def test_missing_duplicate_misplaced_or_incomplete_results_fail(self):
        for rows in (
            self.results[:2],
            [self.results[0], self.results[1], self.results[1]],
            [
                self.results[0],
                replace(self.results[1], document_ids=()),
                self.results[2],
            ],
            [
                self.results[0],
                replace(self.results[1], measurements=()),
                self.results[2],
            ],
            [self.results[0], replace(self.results[1], executions=()), self.results[2]],
        ):
            with self.assertRaises(ValueError):
                self.validate(rows)

    def test_new_model_process_gpu_or_retry_cannot_look_like_reuse(self):
        for key, value in (
            ("pid", 99),
            ("model_instance_id", "reloaded"),
            ("gpu_uuid", "GPU-other"),
        ):
            identity = {**self.identity, key: value}

            with self.assertRaises(ValueError):
                self.validate(
                    [
                        self.results[0],
                        replace(self.results[1], model_identity=identity),
                        self.results[2],
                    ]
                )

        task = {**self.results[1].task, "attempt_number": 1}

        with self.assertRaises(ValueError):
            self.validate(
                [self.results[0], replace(self.results[1], task=task), self.results[2]]
            )


class PipelineStartupTests(unittest.TestCase):
    def setUp(self):
        AcceptanceTests.setUp(self)

    def run_mock_pipeline(
        self,
        directory,
        *,
        fail=False,
        trace_fail=False,
        cleanup_fail=False,
        shutdown_fail=False,
        expected_placement=False,
        changed_placement=False,
    ):
        class UnboundConf:
            master = None
            bound = False

            def setAppName(self, value):
                return self

            def setMaster(self, value):
                self.master = value

                return self

            def set(self, name, value):
                return self

            def get(self, name, default=None):
                return (
                    self.master
                    if name == "spark.master" and self.master is not None
                    else default
                )

        conf = UnboundConf()
        context = Mock()

        if shutdown_fail:
            context.stop.side_effect = RuntimeError("shutdown failed")

        def start_context(*, conf):

            self.assertEqual(conf.master, "spark://ecetesla1.uwaterloo.ca:17377")
            conf.bound = True

            return context

        manifest = directory / "manifest.json"
        manifest.write_text("{}")
        output = directory / "run"
        arguments = [
            "run_pipeline.py",
            "--config",
            str(ROOT / "configs/development-two-gpu.toml"),
            "--manifest",
            str(manifest),
            "--output",
            str(output),
        ]

        if expected_placement:
            config = load_config(ROOT / "configs/development-two-gpu.toml")
            config["execution"]["partition_policy"] = "token_balanced"
            config_path = directory / "config.json"
            config_path.write_text(json.dumps(config))
            arguments[arguments.index("--config") + 1] = str(config_path)
            _, placement = plan_assignments(self.docs, config)

            if changed_placement:
                placement["assignments"][0]["partition_id"] += 1

            expected = directory / "expected-assignments.json"
            expected.write_text(json.dumps(placement))
            arguments.extend(
                [
                    "--expected-assignments",
                    str(expected),
                    "--run-purpose",
                    "calibration",
                ]
            )

        with (
            patch.object(sys, "argv", arguments),
            patch("pyspark.SparkConf", return_value=conf),
            patch("pyspark.SparkContext.getOrCreate", side_effect=start_context),
            patch(
                "spark_llm_summarization.execution.pipeline.prepare_workload",
                return_value=((), self.docs, self.plans),
            ),
            patch(
                "spark_llm_summarization.execution.pipeline.initialize_worker_pool",
                return_value=self.pool,
            ),
            patch(
                "spark_llm_summarization.execution.pipeline.stop_gpu_sampling",
                return_value=[],
                side_effect=(
                    RuntimeError("sampler cleanup failed") if cleanup_fail else None
                ),
            ),
            patch(
                "spark_llm_summarization.execution.pipeline.validate_run_call_traces",
                side_effect=ValueError("missing call trace") if trace_fail else None,
            ),
            patch("spark_llm_summarization.measurement.metrics.analyze_run"),
            patch("spark_llm_summarization.measurement.quality.evaluate_run"),
            patch(
                "spark_llm_summarization.execution.pipeline.plan_assignments",
                wraps=plan_assignments,
            ) as planner,
            patch(
                "spark_llm_summarization.execution.pipeline.execute_documents",
                side_effect=RuntimeError("failed inference") if fail else None,
                return_value=self.results,
            ),
            redirect_stdout(io.StringIO()),
        ):
            if fail or trace_fail or cleanup_fail or changed_placement:
                error = (
                    "Computed placement differs"
                    if changed_placement
                    else (
                        "failed inference"
                        if fail
                        else (
                            "sampler cleanup failed"
                            if cleanup_fail
                            else "missing call trace"
                        )
                    )
                )

                with self.assertRaisesRegex(
                    (RuntimeError, ValueError), error
                ) as raised:
                    run_pipeline()

                notes = getattr(raised.exception, "__notes__", [])

                if fail and cleanup_fail:
                    self.assertTrue(
                        any("sampler cleanup failed" in note for note in notes)
                    )

                if shutdown_fail:
                    self.assertTrue(any("shutdown failed" in note for note in notes))
            else:
                run_pipeline()

        if changed_placement:
            context.stop.assert_not_called()
        else:
            context.stop.assert_called_once()

        if expected_placement:
            self.assertIsNone(planner.call_args.kwargs["saved"])

        return output

    def test_shared_master_is_selected_before_gateway_defaults_are_available(self):
        with tempfile.TemporaryDirectory() as temporary:
            output = self.run_mock_pipeline(Path(temporary))

            self.assertEqual(
                json.loads((output / "accepted.json").read_text())["document_count"], 2
            )

    def test_failed_inference_cannot_write_an_accepted_run(self):
        with tempfile.TemporaryDirectory() as temporary:
            output = self.run_mock_pipeline(Path(temporary), fail=True)

            self.assertFalse((output / "accepted.json").exists())
            self.assertIn(
                "failed inference",
                json.loads((output / "failure.json").read_text())["error"],
            )

            memory = json.loads((output / "host-memory.json").read_text())
            checkpoints = memory["driver_checkpoints"]

            self.assertEqual(checkpoints[-1]["checkpoint"], "job_failed")
            self.assertEqual(checkpoints[-2]["outcome"], "failed")
            self.assertNotIn(
                "after_acceptance", [entry["checkpoint"] for entry in checkpoints]
            )

    def test_host_memory_boundaries_preserve_the_acceptance_clock_endpoint(self):
        with tempfile.TemporaryDirectory() as temporary:
            output = self.run_mock_pipeline(Path(temporary))
            memory = json.loads((output / "host-memory.json").read_text())
            timing = json.loads((output / "timing.json").read_text())
            checkpoints = memory["driver_checkpoints"]
            names = {entry["checkpoint"] for entry in checkpoints}

            self.assertTrue(
                {
                    "job_started",
                    "before_corpus_preparation",
                    "after_corpus_preparation",
                    "before_partition_assignment",
                    "after_partition_assignment",
                    "before_write_outputs",
                    "after_write_outputs",
                    "before_acceptance",
                    "after_acceptance",
                }
                <= names
            )

            for checkpoint in checkpoints:
                if checkpoint["inside_complete_job"]:
                    self.assertLess(
                        checkpoint["monotonic_ns"], timing["finish_monotonic_ns"]
                    )

            self.assertFalse(checkpoints[-1]["inside_complete_job"])
            self.assertGreater(
                checkpoints[-1]["monotonic_ns"], timing["finish_monotonic_ns"]
            )
            self.assertEqual(memory["worker_records"]["status"], "not_observed")

    def test_missing_trace_rejects_an_otherwise_complete_inference_result(self):
        with tempfile.TemporaryDirectory() as temporary:
            output = self.run_mock_pipeline(Path(temporary), trace_fail=True)

            self.assertTrue((output / "summaries.json").exists())
            self.assertFalse((output / "accepted.json").exists())
            self.assertIn(
                "missing call trace",
                json.loads((output / "failure.json").read_text())["error"],
            )

    def test_sampler_failure_still_stops_spark_and_preserves_inference_error(self):
        with tempfile.TemporaryDirectory() as temporary:
            output = self.run_mock_pipeline(
                Path(temporary), fail=True, cleanup_fail=True, shutdown_fail=True
            )

            self.assertIn(
                "failed inference",
                json.loads((output / "failure.json").read_text())["error"],
            )

    def test_sampler_error_is_preserved_if_spark_shutdown_also_fails(self):
        with tempfile.TemporaryDirectory() as temporary:
            self.run_mock_pipeline(
                Path(temporary), cleanup_fail=True, shutdown_fail=True
            )

    def test_expected_assignments_recomputes_and_times_balancing(self):
        with tempfile.TemporaryDirectory() as temporary:
            output = self.run_mock_pipeline(Path(temporary), expected_placement=True)
            timing = json.loads((output / "timing.json").read_text())

            self.assertTrue(timing["includes_configuration_loading"])
            self.assertEqual(
                timing["phases"]["configuration_loading"]["start_monotonic_ns"],
                timing["start_monotonic_ns"],
            )
            components = timing["phases"]["partition_assignment"]["components_seconds"]

            self.assertGreaterEqual(components["sort_seconds"], 0)
            self.assertGreaterEqual(components["greedy_assignment_seconds"], 0)

    def test_changed_expected_membership_fails_before_spark_startup(self):
        with tempfile.TemporaryDirectory() as temporary:
            output = self.run_mock_pipeline(
                Path(temporary), expected_placement=True, changed_placement=True
            )

            self.assertFalse((output / "accepted.json").exists())
            self.assertIn(
                "Computed placement differs",
                json.loads((output / "failure.json").read_text())["error"],
            )

    def test_measured_runs_cannot_replay_placement_without_computing_it(self):
        for purpose in ("calibration", "benchmark"):
            with (
                self.subTest(purpose=purpose),
                tempfile.TemporaryDirectory() as temporary,
            ):
                output = Path(temporary) / "run"
                arguments = [
                    "run_pipeline.py",
                    "--manifest",
                    "unused.json",
                    "--output",
                    str(output),
                    "--assignments",
                    "unused-assignments.json",
                    "--run-purpose",
                    purpose,
                ]
                with (
                    patch.object(sys, "argv", arguments),
                    patch(
                        "spark_llm_summarization.execution.pipeline.load_config"
                    ) as config,
                    patch("pyspark.SparkContext.getOrCreate") as spark,
                    patch("sys.stderr", new_callable=io.StringIO) as error,
                ):
                    with self.assertRaises(SystemExit) as raised:
                        run_pipeline()

                self.assertEqual(raised.exception.code, 2)
                self.assertIn("--expected-assignments", error.getvalue())
                config.assert_not_called()
                spark.assert_not_called()

                self.assertFalse(output.exists())


if __name__ == "__main__":
    unittest.main()
