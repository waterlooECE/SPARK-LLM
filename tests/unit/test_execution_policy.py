"""Matched execution controls and offline stage/regrouping evidence."""

from copy import deepcopy
import csv
from dataclasses import asdict
import json
from pathlib import Path
import tempfile
import unittest

from spark_llm_summarization.artifacts import json_bytes
from spark_llm_summarization.config import load_config
from spark_llm_summarization.experiments.comparisons import validate_comparisons
from spark_llm_summarization.experiments.execution_policy import (
    execution_evidence,
    execution_policy_reports,
)
from spark_llm_summarization.experiments.export_data import comparison_points
from spark_llm_summarization.experiments.exports import write_tables
from spark_llm_summarization.models import ChunkSummary
from spark_llm_summarization.summarization.merge import build_merge_plan


ROOT = Path(__file__).resolve().parents[2]


class ExecutionPolicyTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.storage, conditions, self.rows = {}, [], []
        for mode, duration in (("document_owned", 100), ("independent_chunks", 80)):
            config = load_config(ROOT / "configs/default.toml")
            config["execution"].update(
                scheduling_mode=mode, partition_policy="token_balanced",
                partitions=2, gpu_workers=2,
            )
            config["chunking"]["max_source_tokens"] = 2
            config["batching"]["chunk_width"] = 1
            self.storage[mode] = config
            conditions.append(dict(
                id=mode, config=mode, manifest_sha256="same-source",
                assignments_sha256="same-membership", policy="token_balanced",
                partitions=2, gpu_workers=2,
            ))
            self.rows.append(dict(
                condition_id=mode, run_id="r001-" + mode, repetition=1,
                state="success", complete_job_seconds=duration,
                documents_per_second=2 / duration, plan_sha256="same-graph",
                work=dict(chunk_calls=3, merge_calls=1, generated_tokens=8),
                work_by_stage=dict(
                    chunk=dict(generated_tokens=6), merge=dict(generated_tokens=2)
                ),
                realized_batch_widths={"1": 4}, worker_memory_peaks={},
                rouge_l_f1=0.4, human_review_status="pending",
                output_hashes={"a": "same", "b": "same"},
                execution_policy_evidence=dict(scheduling_mode=mode, stages={}),
            ))

        self.group = dict(
            id="execution", kind="execution_policy", conditions=list(self.storage)
        )
        self.plan = dict(conditions=conditions, comparisons=[self.group], repetitions=2)
        self.plans = {"a": asdict(build_merge_plan("a", 2, fan_in=2)),
                      "b": asdict(build_merge_plan("b", 1, fan_in=2))}
        chunks = [asdict(ChunkSummary("a", i, "s", (20,))) for i in range(2)]
        single = asdict(ChunkSummary("b", 0, "s", (20,)))
        self.partitions = [
            dict(
                phase="chunks", partition_id=0, task=dict(host="w0"),
                document_ids=["a", "b"], executions=[],
                chunk_summaries=[chunks[0], single],
            ),
            dict(
                phase="chunks", partition_id=1, task=dict(host="w1"),
                document_ids=["a"], executions=[], chunk_summaries=[chunks[1]],
            ),
        ]
        for partition, identifier, summaries in ((0, "a", chunks), (1, "b", [single])):
            self.partitions.append(dict(
                phase="merges", partition_id=partition, task=dict(host=f"w{partition}"),
                document_ids=[identifier], chunk_summaries=[],
                executions=[dict(
                    summary=dict(document_id=identifier, summary="s"),
                    chunk_summaries=summaries, plan=self.plans[identifier],
                )],
            ))

        self.layout = [
            dict(document_id="a", chunk_id=0, partition_id=0, source_token_count=2),
            dict(document_id="a", chunk_id=1, partition_id=1, source_token_count=2),
            dict(document_id="b", chunk_id=0, partition_id=0, source_token_count=2),
        ]
        self.metrics = dict(
            scheduling_mode="independent_chunks",
            driver_phases={"spark_repartition_and_document_execution": dict(
                start_monotonic_ns=10**9, finish_monotonic_ns=4 * 10**9, seconds=3.0
            )},
            driver_wall_vs_monotonic_drift_seconds=0,
            document_tasks=[],
        )
        for phase, launch, finish in (("chunks", 1000, 2100), ("merges", 2300, 3000)):
            for partition in range(2):
                self.metrics["document_tasks"].append(dict(
                    phase=phase, partition_id=partition,
                    task=dict(stage_id=1 if phase == "chunks" else 3),
                    launch_time_ms=launch, finish_time_ms=finish,
                    native_metrics={
                        "Shuffle Read Metrics": {
                            "Remote Bytes Read": 10, "Local Bytes Read": 5,
                        },
                        "Shuffle Write Metrics": {"Shuffle Bytes Written": 20},
                    },
                ))
        self.save_evidence()

    def save(self, name, value):
        (self.root / name).write_bytes(json_bytes(value))

    def save_evidence(self):
        self.save("resolved-config.json", self.storage["independent_chunks"])
        self.save("plans.json", self.plans)
        self.save("partition-results.json", self.partitions)
        self.save("chunk-layout.json", self.layout)
        self.save(
            "timing.json",
            dict(start_monotonic_ns=0, finish_monotonic_ns=5 * 10**9),
        )
        self.save("assignments.json", dict(assignments=[
            dict(document_id="a", partition_id=0), dict(document_id="b", partition_id=1)
        ]))
        self.save("input-manifest.json", dict(documents=[
            dict(document_id="a", source_token_count=4),
            dict(document_id="b", source_token_count=2),
        ]))
        events = []
        for stage, parents in ((1, []), (2, [1]), (3, [2])):
            events.append({"Event": "SparkListenerStageSubmitted", "Stage Info": {
                "Stage ID": stage, "Parent IDs": parents,
            }})
        for index, task in enumerate(self.metrics["document_tasks"]):
            events.append({"Event": "SparkListenerTaskEnd",
                "Stage ID": task["task"]["stage_id"],
                "Task Info": {
                    "Task ID": index, "Launch Time": task["launch_time_ms"],
                    "Finish Time": task["finish_time_ms"],
                },
                "Task Metrics": task["native_metrics"],
            })
        events.append({"Event": "SparkListenerTaskEnd", "Stage ID": 2,
            "Task Info": {"Task ID": 5, "Launch Time": 2200, "Finish Time": 2250},
            "Task Metrics": {
                "Shuffle Read Metrics": {
                    "Remote Bytes Read": 0, "Local Bytes Read": 0,
                },
                "Shuffle Write Metrics": {"Shuffle Bytes Written": 100},
            },
        })
        events.append({"Event": "SparkListenerApplicationEnd"})
        native = self.root / "raw/spark-events/events_1_fixture"
        native.parent.mkdir(parents=True, exist_ok=True)
        native.write_text("".join(json.dumps(event) + "\n" for event in events))

    def report(self):
        reports = execution_policy_reports(
            self.plan, self.rows, self.storage.__getitem__
        )
        return reports[0]

    def test_validator_allows_only_mode_and_preserves_original_controls(self):
        original = deepcopy(self.storage)
        result = validate_comparisons(
            [self.group], self.plan["conditions"], self.storage.__getitem__
        )

        self.assertEqual(result, [self.group])
        self.assertEqual(self.storage, original)
        for section, key, value in (
            ("batching", "chunk_width", 2),
            ("batching", "max_inflight_documents", 3),
            ("chunking", "max_source_tokens", 4),
            ("execution", "gpu_workers", 3),
            ("execution", "partitions", 3),
            ("execution", "partition_policy", "equal_count"),
            ("generation", "max_new_tokens", 128),
        ):
            with self.subTest(section=section, key=key):
                self.storage["independent_chunks"][section][key] = value
                with self.assertRaises(ValueError):
                    validate_comparisons(
                        [self.group], self.plan["conditions"], self.storage.__getitem__
                    )
                self.storage = deepcopy(original)

    def test_validator_rejects_changed_source_placement_duplicate_modes_or_stage(self):
        for key in ("manifest_sha256", "assignments_sha256", "stage"):
            original = deepcopy(self.plan["conditions"])
            self.plan["conditions"][1][key] = "changed"
            with self.subTest(key=key), self.assertRaises(ValueError):
                validate_comparisons(
                    [self.group], self.plan["conditions"], self.storage.__getitem__
                )
            self.plan["conditions"] = original

        execution = self.storage["independent_chunks"]["execution"]
        execution["scheduling_mode"] = "document_owned"
        with self.assertRaisesRegex(ValueError, "one document-owned"):
            validate_comparisons(
                [self.group], self.plan["conditions"], self.storage.__getitem__
            )

    def test_pairs_keep_direction_quality_work_and_incomplete_repetitions(self):
        missing = deepcopy(self.rows[1])
        missing.update(repetition=2, state="excluded")
        self.rows.append(missing)

        report = self.report()

        self.assertFalse(report["complete"])
        self.assertEqual(report["completed_repetitions"], 1)
        self.assertEqual(report["seconds_saved"]["mean"], 20)
        self.assertEqual(report["speedup"]["mean"], 1.25)
        pair = report["repetitions"][0]
        self.assertTrue(pair["output_hashes_equal"])
        self.assertEqual(
            pair["candidate"]["execution"]["scheduling_mode"], "independent_chunks"
        )
        incomplete = report["incomplete_repetitions"][0]["unavailable_conditions"]
        self.assertEqual(incomplete["independent_chunks"], "excluded")

    def test_duplicate_repetitions_or_changed_graph_and_logical_work_are_rejected(self):
        original = deepcopy(self.rows)
        self.rows.append(deepcopy(self.rows[0]))
        with self.assertRaisesRegex(ValueError, "Duplicate condition"):
            self.report()

        self.rows = deepcopy(original)
        self.rows[1]["plan_sha256"] = "changed"
        with self.assertRaisesRegex(ValueError, "merge graph"):
            self.report()

        self.rows = deepcopy(original)
        self.rows[1]["work"]["chunk_calls"] = 4
        self.rows[1]["realized_batch_widths"] = {"1": 5}
        with self.assertRaisesRegex(ValueError, "required chunk/merge work"):
            self.report()

    def test_native_stages_shuffle_and_physical_destinations_are_retained(self):
        evidence = execution_evidence(self.root, self.metrics)

        self.assertEqual(evidence["chunk_to_merge_stage_gap_seconds"], 0.2)
        self.assertEqual(evidence["stages"]["chunks"]["shuffle_read_bytes"], 30)
        self.assertEqual(evidence["stages"]["merges"]["shuffle_write_bytes"], 40)
        shuffle_stage = evidence["native_execution_stages"]["2"]
        self.assertEqual(shuffle_stage["shuffle_write_bytes"], 100)
        self.assertEqual(len(evidence["chunk_destinations"]), 3)
        self.assertEqual(evidence["merge_destinations"][0]["host"], "w0")

        self.metrics["document_tasks"][0]["native_metrics"] = {}
        evidence = execution_evidence(self.root, self.metrics)
        self.assertIsNone(evidence["stages"]["chunks"]["shuffle_read_bytes"])

    def test_missing_stages_or_omitted_barrier_costs_are_rejected(self):
        changed = deepcopy(self.metrics)
        changed["document_tasks"].pop()
        with self.assertRaisesRegex(ValueError, "required physical stage"):
            execution_evidence(self.root, changed)

        changed = deepcopy(self.metrics)
        phase = changed["driver_phases"]["spark_repartition_and_document_execution"]
        phase.update(finish_monotonic_ns=2500000000, seconds=1.5)
        with self.assertRaisesRegex(ValueError, "omits stage/barrier"):
            execution_evidence(self.root, changed)

        changed = deepcopy(self.metrics)
        changed["document_tasks"][-1]["launch_time_ms"] = 2000
        with self.assertRaisesRegex(ValueError, "global chunk-stage barrier"):
            execution_evidence(self.root, changed)

    def test_layout_regrouping_and_final_membership_cannot_be_changed(self):
        original = deepcopy(self.partitions)
        self.partitions[0]["chunk_summaries"].pop()
        self.save_evidence()
        with self.assertRaisesRegex(ValueError, "cover the recorded layout"):
            execution_evidence(self.root, self.metrics)

        self.partitions = deepcopy(original)
        self.partitions[2]["executions"][0]["chunk_summaries"].reverse()
        self.save_evidence()
        with self.assertRaisesRegex(ValueError, "Regrouping changed"):
            execution_evidence(self.root, self.metrics)

        self.partitions = deepcopy(original)
        self.partitions[2]["document_ids"] = []
        self.save_evidence()
        with self.assertRaisesRegex(ValueError, "merge placement"):
            execution_evidence(self.root, self.metrics)

        self.partitions = original
        self.layout[0]["source_token_count"] = 1
        self.save_evidence()
        with self.assertRaisesRegex(ValueError, "source boundaries"):
            execution_evidence(self.root, self.metrics)

    def test_existing_table_export_keeps_run_ids_and_execution_evidence(self):
        paired = self.report()
        report = dict(
            policy_comparisons=[], strong_scaling=[], weak_scaling=[], workload_size=[],
            execution_policy_comparisons=[paired], attempts=[],
        )
        points = comparison_points(report, self.plan)
        data = dict(
            purpose="calibration", campaign_id="fixture", complete=False,
            comparisons=points, conditions=[], runs=[], workers=[], stages=[],
            phases=[], batches=[], dependencies=[],
        )

        write_tables(data, report, self.root / "tables")

        self.assertEqual(
            {point["metric"] for point in points}, {"seconds_saved", "speedup"}
        )
        path = self.root / "tables/execution-policy-pairs.csv"
        with path.open(newline="") as stream:
            rows = list(csv.DictReader(stream))
        self.assertEqual(float(rows[0]["seconds_saved"]), 20)
        self.assertEqual(
            json.loads(rows[0]["candidate"])["run_id"], "r001-independent_chunks"
        )
        self.assertIn("execution", json.loads(rows[0]["candidate"]))
