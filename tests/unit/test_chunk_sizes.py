from copy import deepcopy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from spark_llm_summarization.config import load_config
from spark_llm_summarization.experiments.capacity import main as capacity_main
from spark_llm_summarization.experiments.chunk_sizes import (
    chunk_size_reports,
    input_volume_reports,
    input_volume_requirements,
    scalar_size_reports,
)
from spark_llm_summarization.experiments.comparisons import validate_comparisons


ROOT = Path(__file__).resolve().parents[2]


class ChunkSizeTests(unittest.TestCase):
    def test_scalar_sizes_keep_declared_reference_and_missing_cells(self):
        storage, plan, rows = self.group()
        selected = [condition for condition in plan["conditions"]
                    if storage[condition["config"]]["batching"]["chunk_width"] == 1]
        identifiers = [condition["id"] for condition in selected]
        plan["conditions"] = selected
        plan["comparisons"] = [dict(id="scalar", kind="scalar_chunk_size", conditions=identifiers)]
        rows = [run for run in rows if run["condition_id"] in identifiers]
        validate_comparisons(plan["comparisons"], selected, storage.__getitem__)
        report = scalar_size_reports(plan, rows, storage.__getitem__)[0]
        self.assertEqual(report["reference_source_tokens"], 1024)
        self.assertEqual([p["seconds_saved"]["median"] for p in report["contrasts"]], [30, 50])

        rows[-1]["state"] = "failed"
        report = scalar_size_reports(plan, rows, storage.__getitem__)[0]
        self.assertFalse(report["complete"])
        self.assertEqual(report["contrasts"][-1]["speedup"]["n"], 0)
        storage[identifiers[-1]]["batching"]["chunk_width"] = 2
        with self.assertRaisesRegex(ValueError, "width one"):
            validate_comparisons(plan["comparisons"], selected, storage.__getitem__)

    def test_input_volume_keeps_missing_repetitions_and_rejects_changed_controls(self):
        storage, plan, rows = self.group()
        identifiers = ["s1024-b1", "s2048-b1", "s1024-b2"]
        plan["conditions"] = [row for row in plan["conditions"] if row["id"] in identifiers]
        plan["comparisons"] = [
            dict(id="volume", kind="input_volume", conditions=identifiers)
        ]
        plan["campaign_id"] = "test"
        plan["repetitions"] = 2
        rows = [row for row in rows if row["condition_id"] in identifiers]
        next(row for row in rows if row["condition_id"] == "s1024-b2")["repetition"] = 2

        requirements = input_volume_requirements(plan, storage.__getitem__)
        self.assertEqual(len(requirements["comparisons"]), 6)
        report = input_volume_reports(plan, rows, storage.__getitem__)[0]
        wider = next(pair for pair in report["contrasts"] if pair["kind"] == "wider_batch")
        self.assertFalse(report["complete"])
        self.assertNotIn("unmatched_batch_widths", report)
        self.assertEqual(wider["speedup"]["n"], 0)
        self.assertEqual(len(wider["incomplete_repetitions"]), 2)

        for fault in ("admission", "missing_partner", "tokens"):
            configs, invalid = deepcopy((storage, plan))
            if fault == "admission":
                configs["s1024-b2"]["batching"]["max_inflight_documents"] += 1
            elif fault == "missing_partner":
                invalid["comparisons"][0]["conditions"].remove("s2048-b1")
            else:
                configs["s2048-b1"]["chunking"]["max_source_tokens"] += 1

            with self.subTest(fault=fault), self.assertRaises(ValueError):
                validate_comparisons(
                    invalid["comparisons"], invalid["conditions"], configs.__getitem__
                )

        candidate = next(row for row in rows if row["condition_id"] == "s1024-b2")
        candidate["repetition"] = 1
        candidate["plan_sha256"] = "changed-short-input-graph"
        with self.assertRaisesRegex(ValueError, "processing graph"):
            input_volume_reports(plan, rows, storage.__getitem__)

    def input_volume_group(self):
        """Build six exact matched levels plus a separately declared width sixteen."""
        old_configs, old_plan, old_runs = self.group()
        config_template = old_configs["s2048-b1"]
        condition_template = next(
            row for row in old_plan["conditions"] if row["id"] == "s2048-b1"
        )
        run_template = next(
            row for row in old_runs if row["condition_id"] == "s2048-b1"
        )
        widths = (1, 2, 4, 8, 12, 15, 16)
        cells = {(2048, width) for width in widths}
        cells.update((2048 * width, 1) for width in widths if width != 16)
        storage, conditions, runs = {}, [], []

        for size, width in sorted(cells):
            identifier = f"s{size}-b{width}"
            config = deepcopy(config_template)
            config["chunking"]["max_source_tokens"] = size
            config["batching"]["chunk_width"] = width
            storage[identifier] = config
            condition = dict(condition_template, id=identifier, config=identifier)
            conditions.append(condition)
            chunks = 983040 // size

            for repetition in (1, 2, 3):
                run = deepcopy(run_template)
                run.update(
                    condition_id=identifier,
                    run_id=f"r{repetition:03d}-{identifier}",
                    repetition=repetition,
                    plan_sha256=f"graph-{size}",
                    complete_job_seconds=100 + repetition,
                    work=dict(
                        chunk_calls=chunks,
                        merge_calls=1,
                        generated_tokens=(chunks + 1) * 20,
                        padding_tokens=width - 1,
                        eos_inactive_slots=width,
                    ),
                    work_by_stage={
                        "chunk": {"generated_tokens": chunks * 20},
                        "merge": {"generated_tokens": 20},
                    },
                    realized_batch_widths=(
                        {"1": chunks + 1}
                        if width == 1 else {"1": 1, str(width): chunks // width}
                    ),
                )
                runs.append(run)

        group = dict(
            id="input-shape",
            kind="input_volume",
            conditions=list(storage),
            unmatched_batch_widths=[16],
        )
        plan = dict(
            campaign_id="test",
            conditions=conditions,
            comparisons=[group],
            repetitions=3,
        )
        return storage, plan, runs

    def test_explicit_unmatched_width_has_only_a_baseline_batch_contrast(self):
        storage, plan, rows = self.input_volume_group()

        retained = validate_comparisons(
            plan["comparisons"], plan["conditions"], storage.__getitem__
        )
        report = input_volume_reports(plan, rows, storage.__getitem__)[0]
        requirements = input_volume_requirements(plan, storage.__getitem__)

        self.assertEqual(retained[0]["unmatched_batch_widths"], [16])
        self.assertEqual(len(plan["conditions"]), 12)
        self.assertEqual(len(rows), 36)
        self.assertTrue(report["complete"])
        self.assertEqual(report["unmatched_batch_widths"], [16])
        self.assertEqual(len(report["contrasts"]), 16)
        self.assertEqual(len(requirements["comparisons"]), 48)
        extra = [
            contrast for contrast in report["contrasts"]
            if contrast["level"] in (16, 32768)
        ]
        self.assertEqual(
            [(contrast["kind"], contrast["level"]) for contrast in extra],
            [("wider_batch", 16)],
        )
        self.assertEqual(extra[0]["completed_repetitions"], 3)
        self.assertFalse(
            any(
                "s32768-b1" in identifier
                for pair in requirements["comparisons"] for identifier in pair
            )
        )

        plan["comparisons"][0]["unmatched_batch_widths"].append(15)
        self.assertEqual(retained[0]["unmatched_batch_widths"], [16])

    def test_unmatched_declaration_does_not_hide_missing_scalar_partners(self):
        for declaration in (
            "absent", None, [], [0], [1], [True], [16.0], [16, 16],
            [32], [15, 16], "16", (16,),
        ):
            storage, plan, _ = self.input_volume_group()
            group = plan["comparisons"][0]
            if declaration == "absent":
                del group["unmatched_batch_widths"]
            else:
                group["unmatched_batch_widths"] = declaration

            with self.subTest(declaration=declaration), self.assertRaises(ValueError):
                validate_comparisons(
                    plan["comparisons"], plan["conditions"], storage.__getitem__
                )

        for fault in ("required_scalar", "unmatched_batch", "admission", "wrong_kind"):
            storage, plan, _ = self.input_volume_group()
            group = plan["comparisons"][0]
            if fault == "required_scalar":
                group["conditions"].remove("s24576-b1")
            elif fault == "unmatched_batch":
                group["conditions"].remove("s2048-b16")
            elif fault == "admission":
                storage["s2048-b16"]["batching"]["max_inflight_documents"] += 1
            else:
                group["kind"] = "chunk_size_batching"

            with self.subTest(fault=fault), self.assertRaises(ValueError):
                validate_comparisons(
                    plan["comparisons"], plan["conditions"], storage.__getitem__
                )

    def test_missing_unmatched_run_stays_required_without_invalidating_other_pairs(self):
        storage, plan, rows = self.input_volume_group()
        rows = [
            row for row in rows
            if row["run_id"] != "r002-s2048-b16"
        ]

        report = input_volume_reports(plan, rows, storage.__getitem__)[0]
        requirements = input_volume_requirements(plan, storage.__getitem__)
        extra = next(
            contrast for contrast in report["contrasts"]
            if contrast["kind"] == "wider_batch" and contrast["level"] == 16
        )

        self.assertFalse(report["complete"])
        self.assertEqual(extra["completed_repetitions"], 2)
        self.assertEqual(len(extra["incomplete_repetitions"]), 1)
        self.assertEqual(extra["incomplete_repetitions"][0]["repetition"], 2)
        self.assertTrue(
            all(
                contrast["complete"] for contrast in report["contrasts"]
                if contrast is not extra
            )
        )
        self.assertEqual(len(requirements["comparisons"]), 48)
        self.assertIn(
            ["r002-s2048-b1", "r002-s2048-b16"], requirements["comparisons"]
        )

    def group(self):
        storage, conditions, rows = {}, [], []
        base = load_config(ROOT / "configs/default.toml")

        for size, durations in ((1024, (120, 80)), (2048, (90, 60)), (4096, (70, 55))):
            for width, duration in zip((1, 2), durations):
                identifier = f"s{size}-b{width}"
                config = deepcopy(base)
                config["execution"]["partition_policy"] = "token_balanced"
                config["chunking"]["max_source_tokens"] = size
                config["batching"]["chunk_width"] = width
                storage[identifier] = config
                conditions.append(
                    dict(
                        id=identifier,
                        policy="token_balanced",
                        config=identifier,
                        manifest_sha256="same-source",
                        assignments_sha256="same-membership",
                        gpu_workers=3,
                        partitions=12,
                    )
                )
                chunks = 8192 // size
                rows.append(
                    dict(
                        condition_id=identifier,
                        run_id=identifier,
                        repetition=1,
                        policy="token_balanced",
                        state="success",
                        plan_sha256=f"graph-{size}",
                        complete_job_seconds=duration,
                        work=dict(
                            chunk_calls=chunks,
                            merge_calls=1,
                            generated_tokens=(chunks + 1) * 20,
                            padding_tokens=width - 1,
                            eos_inactive_slots=width,
                        ),
                        work_by_stage={
                            "chunk": {"generated_tokens": chunks * 20},
                            "merge": {"generated_tokens": 20},
                        },
                        worker_memory_peaks={
                            "worker": dict(
                                pytorch_peak_allocated_bytes=size * width * 10,
                                pytorch_peak_reserved_bytes=size * width * 20,
                                sampled_device_memory_peak_bytes=size * width * 30,
                            )
                        },
                        realized_batch_widths=(
                            {"1": chunks + 1}
                            if width == 1
                            else {"1": 1, "2": chunks // 2}
                        ),
                        rouge_l_f1=0.40 + size / 100000 + width / 1000,
                        human_review_status="pending",
                        output_hashes={"document": identifier},
                    )
                )

        group = dict(id="sizes", kind="chunk_size_batching", conditions=list(storage))

        return (
            storage,
            dict(conditions=conditions, comparisons=[group], repetitions=1),
            rows,
        )

    def report(self, storage, plan, rows):
        return chunk_size_reports(plan, rows, storage.__getitem__)[0]

    def test_size_effects_allow_changed_graphs_and_keep_batching_matched_with_work_quality_and_memory(
        self,
    ):
        storage, plan, rows = self.group()
        validate_comparisons(
            plan["comparisons"], plan["conditions"], storage.__getitem__
        )
        report = self.report(storage, plan, rows)

        self.assertTrue(report["complete"])
        self.assertEqual(report["chunk_source_tokens"], [1024, 2048, 4096])
        batching = report["batching_by_chunk_size"][0]

        self.assertEqual(batching["seconds_saved"]["median"], 40)
        self.assertEqual(batching["speedup"]["median"], 1.5)
        pair = batching["repetitions"][0]

        self.assertTrue(pair["processing_graph_equal"])
        self.assertFalse(pair["output_hashes_equal"])
        self.assertEqual(pair["candidate"]["chunk_batch_histogram"], {"2": 4})
        self.assertEqual(
            pair["candidate"]["worker_memory_peaks"]["worker"][
                "pytorch_peak_allocated_bytes"
            ],
            20480,
        )
        self.assertEqual(pair["candidate"]["human_review_status"], "pending")
        effect = report["chunk_size_effects"][0]

        self.assertEqual(effect["reference_chunk_source_tokens"], 1024)
        self.assertEqual(effect["seconds_saved"]["median"], 30)
        pair = effect["repetitions"][0]

        self.assertFalse(pair["processing_graph_equal"])
        self.assertNotEqual(pair["baseline"]["work"], pair["candidate"]["work"])
        self.assertNotEqual(pair["rouge_l_f1_difference"], 0)

    def test_failed_large_cell_retains_feasible_pairs_and_explicit_incomplete_states(
        self,
    ):
        storage, plan, rows = self.group()
        rows[-1] = {**rows[-1], "state": "failed"}
        report = self.report(storage, plan, rows)

        self.assertFalse(report["complete"])
        self.assertTrue(report["batching_by_chunk_size"][0]["complete"])
        missing = report["batching_by_chunk_size"][-1]

        self.assertFalse(missing["complete"])
        self.assertEqual(missing["speedup"]["n"], 0)
        self.assertEqual(
            missing["incomplete_repetitions"][0]["unavailable_conditions"],
            {"s4096-b2": "failed"},
        )
        self.assertTrue(report["chunk_size_effects"][1]["complete"])
        self.assertFalse(report["chunk_size_effects"][-1]["complete"])

    def test_different_repetitions_cannot_supply_a_pair(self):
        storage, plan, rows = self.group()
        plan["repetitions"] = 2
        rows[-1]["repetition"] = 2
        missing = self.report(storage, plan, rows)["batching_by_chunk_size"][-1]

        self.assertEqual(missing["completed_repetitions"], 0)
        self.assertEqual(len(missing["incomplete_repetitions"]), 2)

    def test_fixed_size_graph_changes_and_duplicate_rows_are_rejected(self):
        storage, plan, rows = self.group()

        with self.assertRaisesRegex(ValueError, "Duplicate"):
            self.report(storage, plan, [*rows, rows[0]])

        with self.assertRaisesRegex(ValueError, "Duplicate"):
            self.report(storage, plan, [*rows, {**rows[0], "state": "failed"}])

        rows[-1]["plan_sha256"] = "changed-at-same-size"

        with self.assertRaisesRegex(ValueError, "graph"):
            self.report(storage, plan, rows)

    def test_invalid_grids_and_changed_controls_are_rejected(self):
        for corruption in (
            "source",
            "membership",
            "policy",
            "output",
            "merge",
            "admission",
            "schedule",
            "missing_cell",
            "width",
            "zero_size",
        ):
            storage, plan, _ = self.group()
            condition = plan["conditions"][-1]
            config = storage[condition["config"]]

            if corruption == "source":
                condition["manifest_sha256"] = "other"
            elif corruption == "membership":
                condition["assignments_sha256"] = "other"
            elif corruption == "policy":
                config["execution"]["partition_policy"] = condition["policy"] = (
                    "equal_count"
                )
            elif corruption == "output":
                config["generation"]["max_new_tokens"] += 1
            elif corruption == "merge":
                config["merge"]["max_source_tokens"] -= 1
            elif corruption == "admission":
                config["batching"]["max_inflight_documents"] += 1
            elif corruption == "schedule":
                config["execution"]["scheduling_mode"] = "independent_chunks"
            elif corruption == "missing_cell":
                plan["comparisons"][0]["conditions"].pop()
            elif corruption == "width":
                config["batching"]["chunk_width"] = 4
            else:
                config["chunking"]["max_source_tokens"] = 0

            with self.subTest(corruption=corruption), self.assertRaises(ValueError):
                validate_comparisons(
                    plan["comparisons"], plan["conditions"], storage.__getitem__
                )

    def test_capacity_override_is_saved_and_failure_does_not_reduce_it(self):
        for widths in ([1], [1, 2]):
            with (
                self.subTest(widths=widths),
                tempfile.TemporaryDirectory() as temporary,
            ):
                output = Path(temporary) / "capacity"
                argv = [
                    "check_batch_capacity",
                    "--config",
                    str(ROOT / "configs/default.toml"),
                    "--chunk-source-tokens",
                    "4096",
                    "--widths", *map(str, widths),
                    "--output",
                    str(output),
                ]
                with (
                    patch("sys.argv", argv),
                    patch("pyspark.SparkConf"),
                    patch("pyspark.SparkContext.getOrCreate") as context,
                    patch(
                        "spark_llm_summarization.experiments.capacity.initialize_worker_pool",
                        side_effect=RuntimeError("fixture capacity failure"),
                    ),
                ):
                    with self.assertRaisesRegex(
                        RuntimeError, "fixture capacity failure"
                    ):
                        capacity_main()

                    context.return_value.stop.assert_called_once()

                saved = json.loads((output / "resolved-config.json").read_text())
                failure = json.loads((output / "failure.json").read_text())

                self.assertEqual(saved["chunking"]["max_source_tokens"], 4096)
                self.assertIn("fixture capacity failure", failure["error"])
                self.assertEqual(failure["widths"], widths)
                self.assertFalse((output / "capacity.json").exists())


if __name__ == "__main__":
    unittest.main()
