"""Check the CPU mechanism against production ordering and explicit queue examples."""

from collections import Counter
import json
from pathlib import Path
import subprocess
import sys
import unittest

from spark_llm_summarization.artifacts import file_sha256
from spark_llm_summarization.experiments.admission import (
    campaign_screen,
    compare_admission,
    fifo_schedule,
    fixture_screen,
)
from spark_llm_summarization.experiments.analysis import report_campaign
from spark_llm_summarization.summarization.merge import build_merge_plan
from tests.fixtures.campaigns import CampaignFixture


def plans_for(counts, *, fan_in=128):
    return [
        build_merge_plan(f"doc-{index}", count, fan_in=fan_in)
        for index, count in enumerate(counts)
    ]


class AdmissionTests(unittest.TestCase):
    def test_multi_chunk_fifo_can_admit_earlier_without_changing_dispatch(self):
        for width in (1, 4):
            result = compare_admission(plans_for([2, 9, 3, 8]), width=width)

            self.assertTrue(result["baseline_matches_production"])
            self.assertFalse(result["dispatch_changes"])
            self.assertNotEqual(
                result["window"]["admissions"], result["rolling"]["admissions"]
            )
            self.assertEqual(result["chunk_batches_saved"], 0)

    def test_early_pass_through_can_fill_a_later_chunk_batch(self):
        result = compare_admission(plans_for([1, 4, 1, 4]), width=4)

        self.assertTrue(result["baseline_matches_production"])
        self.assertTrue(result["dispatch_changes"])
        self.assertEqual(result["window"]["chunk_batches"], 4)
        self.assertEqual(result["rolling"]["chunk_batches"], 3)
        self.assertEqual(
            result["rolling"]["calls"][1],
            dict(
                stage="chunk",
                nodes=["doc-1/chunk:3", "doc-2/chunk:0"],
            ),
        )
        self.assertEqual(
            result["rolling"]["calls"][2],
            dict(
                stage="merge",
                nodes=["doc-1/merge:0:0"],
            ),
        )

    def test_a_late_pass_through_does_not_jump_an_already_ready_merge(self):
        for width in (1, 4):
            result = compare_admission(plans_for([9, 1, 8, 1]), width=width)

            self.assertTrue(result["baseline_matches_production"])
            self.assertFalse(result["dispatch_changes"])

    def test_all_single_chunk_documents_remain_limited_by_admission(self):
        result = compare_admission(plans_for([1] * 5), width=4)

        self.assertFalse(result["dispatch_changes"])
        self.assertEqual(
            [len(call["nodes"]) for call in result["rolling"]["calls"]], [2, 2, 1]
        )

    def test_recursive_fifo_mismatch_cannot_be_reported_as_a_rolling_effect(self):
        result = compare_admission(plans_for([5, 6, 3, 2], fan_in=2))

        self.assertFalse(result["baseline_matches_production"])
        self.assertIsNone(result["dispatch_changes"])
        self.assertIsNone(result["chunk_batches_saved"])

    def test_each_logical_node_runs_once_with_predecessors_complete(self):
        plans = plans_for([1, 9, 5, 2], fan_in=2)
        result = fifo_schedule(plans, width=4, admission=2, rolling=True)
        predecessors = {
            f"{plan.document_id}/{node.node_id}": {
                f"{plan.document_id}/{key}" for key in node.predecessor_ids
            }
            for plan in plans
            for node in plan.nodes
        }
        observed, counts = set(), Counter()

        for call in result["calls"]:
            self.assertLessEqual(
                len(call["nodes"]), 4 if call["stage"] == "chunk" else 1
            )
            for node in call["nodes"]:
                self.assertTrue(predecessors.get(node, set()) <= observed)
                counts[node] += 1
            observed.update(call["nodes"])

        expected_calls = sum(plan.chunk_count + len(plan.nodes) for plan in plans)
        self.assertEqual(len(observed), expected_calls)
        self.assertTrue(all(count == 1 for count in counts.values()))
        self.assertLessEqual(result["peak_admitted_documents"], 2)
        self.assertEqual(len(result["completions"]), len(plans))

    def test_invalid_bounds_and_duplicate_ids_fail(self):
        plans = plans_for([2, 3])
        for field, value in (("width", 0), ("admission", False), ("width", 1.5)):
            arguments = dict(width=4, admission=2, rolling=True)
            arguments[field] = value
            with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                fifo_schedule(plans, **arguments)

        with self.assertRaisesRegex(ValueError, "unique"):
            compare_admission([plans[0], plans[0]])

    def test_empty_partition_and_fixture_screen_are_deterministic(self):
        result = compare_admission([])

        self.assertTrue(result["baseline_matches_production"])
        self.assertEqual(result["window"]["calls"], [])
        self.assertEqual(fixture_screen(), fixture_screen())


class AdmissionCampaignTests(CampaignFixture, unittest.TestCase):
    def test_first_accepted_graphs_are_replayed_without_changing_evidence(self):
        directory, plan = self.freeze(purpose="benchmark")
        self.execute(directory, executor=self.successful_executor)
        report_campaign(directory)
        before = {
            str(path): file_sha256(path)
            for path in directory.rglob("*")
            if path.is_file()
        }

        result = campaign_screen(directory)

        self.assertEqual(len(result["cases"]), 3 * len(plan["conditions"]))
        self.assertTrue(
            all(case["run_id"].startswith("r001-") for case in result["cases"])
        )
        self.assertIn("plan.json", result["input_files"])
        self.assertEqual(
            before,
            {
                str(path): file_sha256(path)
                for path in directory.rglob("*")
                if path.is_file()
            },
        )

    def test_incomplete_campaign_is_rejected_before_replay(self):
        directory, _ = self.freeze(purpose="benchmark")
        report_campaign(directory)

        with self.assertRaisesRegex(ValueError, "completed"):
            campaign_screen(directory)

    def test_running_study_is_rejected_before_reading_its_campaign(self):
        (self.root / "status.json").write_text(json.dumps(dict(state="running")))

        with self.assertRaisesRegex(ValueError, "stopped"):
            campaign_screen(self.root / "campaign")

    def test_cli_rejects_output_inside_input_before_replay(self):
        script = Path(__file__).resolve().parents[2] / "scripts/check_admission.py"
        output = self.root / "screen.json"

        result = subprocess.run(
            [
                sys.executable,
                str(script),
                "--campaign",
                str(self.root),
                "--output",
                str(output),
            ],
            capture_output=True,
            text=True,
        )

        self.assertEqual(result.returncode, 2)
        self.assertIn("outside", result.stderr)
        self.assertFalse(output.exists())
