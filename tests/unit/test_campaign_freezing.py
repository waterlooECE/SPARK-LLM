"""Campaign freezing checks using shared CPU fixtures."""

import shutil
import unittest
from pathlib import Path
from unittest.mock import patch

from spark_llm_summarization.artifacts import json_bytes, read_json
from spark_llm_summarization.data.workloads import workload_statistics
from spark_llm_summarization.experiments.runner import (
    freeze_campaign,
    load_campaign,
    run_command,
)
from tests.fixtures.campaigns import ROOT, CampaignFixture


class CampaignFreezingTests(CampaignFixture, unittest.TestCase):
    def test_chunk_size_override_rejects_context_overflow_before_creating_campaign(
        self,
    ):
        row = dict(
            id="too-large", manifest=str(self.calibration), chunk_source_tokens=32768
        )

        with self.assertRaisesRegex(ValueError, "prompt"):
            self.freeze(repetitions=1, conditions=[row])

        self.assertFalse((self.root / "campaign").exists())

    def test_chunk_size_example_freezes_without_model_or_corpus_reads(self):
        template = ROOT / "configs/experiments/chunk-size-batching.example.toml"
        text = template.read_text().replace("../local.toml", str(self.base))
        text = text.replace(
            "../../data/processed/workloads-development/calibration.json",
            str(self.calibration),
        )
        text = text.replace(
            "../../data/processed/workloads-development/high.json", str(self.evaluation)
        )
        spec = self.root / "example.toml"
        spec.write_text(text)

        with patch(
            "spark_llm_summarization.execution.pipeline.prepare_workload",
            side_effect=AssertionError("Unexpected corpus read"),
        ):
            plan = freeze_campaign(spec, self.root / "example-campaign")

        self.assertEqual(len(plan["conditions"]), 10)
        self.assertEqual(len(plan["order"]), 30)
        configs = [
            read_json(self.root / "example-campaign" / condition["config"])
            for condition in plan["conditions"]
        ]

        self.assertEqual(
            [
                (
                    config["chunking"]["max_source_tokens"],
                    config["batching"]["chunk_width"],
                )
                for config in configs
            ],
            [
                (size, width)
                for size in (2048, 4096, 8192, 12288, 16384)
                for width in (1, 2)
            ],
        )
        self.assertEqual(plan["comparisons"][0]["kind"], "chunk_size_batching")

    def test_invalid_stage_declarations_and_split_policy_pairs_fail_before_freezing(
        self,
    ):
        for corruption in (
            "no_order",
            "empty",
            "duplicate",
            "unused",
            "missing",
            "unknown",
            "split_pair",
        ):
            conditions = self.staged_conditions()
            stages = ["baseline", "scaling"]

            if corruption == "no_order":
                stages = None
            elif corruption == "empty":
                stages = []
            elif corruption == "duplicate":
                stages.append("baseline")
            elif corruption == "unused":
                stages.append("unused")
            elif corruption == "missing":
                conditions[0].pop("stage")
            elif corruption == "unknown":
                conditions[0]["stage"] = "unknown"
            else:
                conditions[0]["stage"] = "scaling"

            with self.subTest(corruption=corruption), self.assertRaises(ValueError):
                self.freeze(conditions=conditions, stage_order=stages)

            self.assertFalse((self.root / "campaign").exists())

    def test_freeze_is_model_free_paired_reproducible_and_reuses_scaling_membership(
        self,
    ):
        with patch(
            "spark_llm_summarization.execution.pipeline.prepare_workload",
            side_effect=AssertionError("Unexpected corpus read"),
        ):
            directory, first = self.freeze()

        _, same = self.freeze(name="same")
        _, changed = self.freeze(seed=99, name="changed")

        self.assertEqual(first["order"], same["order"])
        self.assertNotEqual(first["order"], changed["order"])
        self.assertEqual(len(first["order"]), 12)

        for left, right in zip(first["order"][::2], first["order"][1::2]):
            self.assertEqual(
                (left["repetition"], left["pair_key"]),
                (right["repetition"], right["pair_key"]),
            )
            self.assertNotEqual(left["condition_id"], right["condition_id"])

        for policy in ("equal_count", "token_balanced"):
            group = [c for c in first["conditions"] if c["policy"] == policy]

            self.assertEqual(len({c["assignments_sha256"] for c in group}), 1)

        self.assertEqual(
            [c["assignments_sha256"] for c in first["conditions"]],
            [c["assignments_sha256"] for c in changed["conditions"]],
        )
        self.assertEqual(load_campaign(directory), first)

    def test_frozen_inputs_and_source_edits_are_detected(self):
        for target in ("source/src/spark_llm_summarization/config.py", "plan.json"):
            directory, plan = self.freeze(
                name="tamper-" + target.split("/")[-1].replace(".", "-")
            )
            (directory / target).write_text("changed")

            with self.assertRaises(ValueError):
                load_campaign(directory)

    def test_relocated_campaign_commands_use_frozen_source_and_timed_assignments(self):
        directory, plan = self.freeze()
        moved = self.root / "moved"
        shutil.move(directory, moved)
        load_campaign(moved)
        run = plan["order"][0]
        command = run_command(moved, plan, run, moved / "attempts" / "example")

        self.assertIn(
            str(moved.resolve() / "source/scripts/submit_cluster.py"), command
        )
        self.assertIn("--expected-assignments", command)
        self.assertNotIn("--assignments", command)
        self.assertTrue(Path(command[command.index("--manifest") + 1]).is_file())

    def test_benchmark_requires_repetitions_disjoint_calibration_and_exclusion_rules(
        self,
    ):
        for repetitions, rules in ((2, True), (3, False)):
            with self.assertRaises(ValueError):
                self.freeze(
                    purpose="benchmark",
                    repetitions=repetitions,
                    rules=rules,
                    name=f"bad-{repetitions}",
                )

        overlap = read_json(self.evaluation)
        overlap["documents"] = read_json(self.calibration)["documents"]
        overlap["statistics"] = workload_statistics(overlap["documents"])
        self.evaluation.write_bytes(json_bytes(overlap))

        with self.assertRaisesRegex(ValueError, "overlaps"):
            self.freeze(purpose="benchmark", name="overlap")

    def test_duplicate_cells_and_unsupported_batch_treatments_fail_before_output(self):
        row = dict(id="first", manifest=str(self.calibration), gpu_workers=1)
        for conditions in (
            [row, {**row, "id": "duplicate"}],
            [{**row, "chunk_width": 0}],
        ):
            with self.assertRaises(ValueError):
                self.freeze(conditions=conditions)

            self.assertFalse((self.root / "campaign").exists())


if __name__ == "__main__":
    unittest.main()
