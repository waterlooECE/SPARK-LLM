"""Check stopping outcomes and execution diagnostics without model inference."""

from copy import deepcopy
from dataclasses import asdict
import unittest

from spark_llm_summarization.publication.diagnostics import (
    batch_boundaries,
    native_tasks,
    stopping_counts,
)
from spark_llm_summarization.publication.compute import compute_saving_series
from spark_llm_summarization.publication.workload import execution_weak_pairs
from spark_llm_summarization.summarization.merge import build_merge_plan


def completed_call(document, node, *, tokens=4, eos=True, cap=False):
    return dict(
        call_id=f"{document}/{node}",
        node_id=node,
        statistics=dict(generated_tokens=tokens, eos_reached=eos, hit_token_cap=cap),
    )


class StoppingTests(unittest.TestCase):
    def setUp(self):
        self.plans = {
            name: asdict(build_merge_plan(name, count, fan_in=2, max_summary_tokens=8))
            for name, count in (("single", 1), ("recursive", 3))
        }
        self.calls = []
        for identifier, plan in self.plans.items():
            nodes = [f"chunk:{index}" for index in range(plan["chunk_count"])]
            nodes.extend(node["node_id"] for node in plan["nodes"])
            self.calls.extend(completed_call(identifier, node) for node in nodes)

        self.calls[0] = completed_call(
            "single", "chunk:0", tokens=8, eos=False, cap=True
        )
        self.calls[-2] = completed_call(
            "recursive", "merge:0:0", tokens=8, eos=False, cap=True
        )
        self.calls[-1] = completed_call("recursive", "merge:1:0", tokens=8)

    def test_final_nodes_include_passthrough_chunks_and_exclude_intermediate_merges(
        self,
    ):
        result = stopping_counts(self.plans, self.calls, 8)

        self.assertEqual(result["final_cap_hits"], 1)
        self.assertEqual(result["final_eos"], 1)
        self.assertEqual(result["documents"], 2)
        self.assertEqual(result["chunk_cap_hits"], 1)
        self.assertEqual(result["merge_cap_hits"], 1)
        self.assertEqual(result["merge_calls"], 2)

    def test_missing_final_and_duplicate_calls_are_rejected(self):
        for calls in (self.calls[:-1], self.calls + [self.calls[0]]):
            with (
                self.subTest(calls=len(calls)),
                self.assertRaisesRegex(ValueError, "exactly once"),
            ):
                stopping_counts(self.plans, calls, 8)

    def test_eos_at_the_limit_is_not_a_cap_hit(self):
        calls = deepcopy(self.calls)
        calls[-1]["statistics"]["hit_token_cap"] = True

        with self.assertRaisesRegex(ValueError, "Stopping flags"):
            stopping_counts(self.plans, calls, 8)


class ExecutionDiagnosticTests(unittest.TestCase):
    def batch_artifacts(self):
        plans = {
            name: asdict(build_merge_plan(name, count, fan_in=4))
            for name, count in (("a", 1), ("b", 2), ("c", 1))
        }
        calls = []
        for index, (document, node, batch) in enumerate(
            [
                ("a", "chunk:0", "first"),
                ("b", "chunk:0", "first"),
                ("b", "chunk:1", "second"),
                ("c", "chunk:0", "third"),
            ]
        ):
            calls.append(
                dict(
                    call_id=f"{document}/{node}",
                    node_id=node,
                    batch_id=batch,
                    dispatch_ns=index,
                    task=dict(partition_id=0),
                )
            )

        return {
            "plans.json": plans,
            "assignments.json": {
                "assignments": [
                    dict(document_id=name, partition_id=0) for name in plans
                ]
            },
            "input-manifest.json": {
                "documents": [dict(document_id=name) for name in plans]
            },
            "calls": calls,
        }

    def test_partial_window_and_partition_endings_are_distinguished(self):
        artifacts = self.batch_artifacts()
        artifacts["calls"].reverse()

        result = batch_boundaries(artifacts, width=2, admission=2)

        self.assertEqual(
            result, dict(physical_batches=3, window_end=1, partition_end=1)
        )

    def test_batch_crossing_a_window_boundary_is_rejected(self):
        artifacts = self.batch_artifacts()
        artifacts["calls"][-1]["batch_id"] = "second"

        with self.assertRaisesRegex(ValueError, "FIFO windows"):
            batch_boundaries(artifacts, width=2, admission=2)

    def test_native_tasks_share_driver_clock_and_retain_gaps(self):
        tasks = [
            dict(
                partition_id=partition,
                launch_time_ms=start,
                finish_time_ms=finish,
                task=dict(host=host, attempt_number=0),
            )
            for partition, host, start, finish in [
                (0, "w1", 1000, 3000),
                (1, "w2", 1010, 2300),
                (2, "w2", 2305, 4000),
            ]
        ]

        records = native_tasks(dict(document_tasks=tasks))

        self.assertEqual(records[0]["start_seconds"], 0)
        self.assertEqual(records[-1]["finish_seconds"], 3)
        self.assertAlmostEqual(
            records[-1]["start_seconds"] - records[-2]["finish_seconds"], 0.005
        )

    def test_execution_weak_efficiency_uses_each_declared_baseline(self):
        observations, pairs = [], []
        for repetition, baseline, candidate in [(1, 10, 15), (2, 100, 100)]:
            for workers, duration in [(1, baseline), (3, candidate)]:
                identifier = f"r{repetition}-p{workers}"
                observations.append(
                    dict(
                        run_id=identifier,
                        policy="equal_count",
                        repetition=repetition,
                        gpu_workers=workers,
                        execution_seconds=duration,
                        source_tokens=100 * workers,
                        chunk_calls=10 * workers,
                        merge_calls=workers,
                        generated_tokens=50 * workers,
                    )
                )
            pairs.append(
                dict(baseline_run=f"r{repetition}-p1", run_id=f"r{repetition}-p3")
            )

        result = execution_weak_pairs(
            dict(observations=observations, weak_scaling=pairs)
        )

        self.assertAlmostEqual(result[0]["execution_time_efficiency"], 2 / 3)
        self.assertEqual(result[1]["execution_time_efficiency"], 1)
        self.assertEqual(result[0]["source_tokens_per_gpu"], 100)
        observations[-1]["repetition"] = 3
        with self.assertRaisesRegex(ValueError, "compatible"):
            execution_weak_pairs(dict(observations=observations, weak_scaling=pairs))

    def test_compute_effects_keep_baseline_and_repetition_identity_after_shuffling(
        self,
    ):
        comparisons = [
            dict(
                baseline=baseline,
                candidate="estimated-compute",
                pairs=[
                    dict(repetition=repetition, percent_time_saved=value)
                    for repetition, value in reversed(list(enumerate(values, start=1)))
                ],
            )
            for baseline, values in [
                ("token-balanced", [-1, 2, -3]),
                ("equal-count", [10, 20, 30]),
            ]
        ]

        series = compute_saving_series(comparisons)

        self.assertEqual(series[0]["values"], [0.1, -0.01])
        self.assertEqual(series[1]["values"], [0.2, 0.02])
        self.assertEqual(series[2]["values"], [0.3, -0.03])
        comparisons[0]["pairs"].pop()
        with self.assertRaisesRegex(ValueError, "both baselines"):
            compute_saving_series(comparisons)
