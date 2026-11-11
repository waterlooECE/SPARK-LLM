"""Reject incomplete or unmatched evidence before publishing budget comparisons."""

from copy import deepcopy
from pathlib import Path
import shutil
import tempfile
import unittest

from spark_llm_summarization.artifacts import read_json
from spark_llm_summarization.experiments.output_budget_analysis import (
    budget_stopping_table,
    checked_budget_comparison,
    validate_budget_grid,
)

ROOT = Path(__file__).resolve().parents[2]


class OutputBudgetAnalysisTests(unittest.TestCase):
    def setUp(self):
        self.data = checked_budget_comparison(ROOT)

    def test_saved_comparison_has_all_budgets_and_reports(self):
        self.assertEqual(len(self.data["observations"]), 18)
        table = budget_stopping_table(self.data)
        self.assertEqual(len(table), 7)
        self.assertEqual(table[1][2:], ["19", "11", "2"])
        self.assertEqual(table[-1][2:], ["14", "2", "0"])

    def test_missing_or_duplicated_pilot_cannot_pass(self):
        rows = self.data["observations"]
        for changed in (rows[:-1], [*rows, rows[0]]):
            with self.subTest(count=len(changed)), self.assertRaises(ValueError):
                validate_budget_grid(changed)

    def test_source_hardware_and_control_mismatches_are_rejected(self):
        for key in (
            "source_identity_sha256",
            "gpu_uuid",
            "fixed_controls_sha256",
            "inference_source_sha256",
        ):
            rows = deepcopy(self.data["observations"])
            rows[0][key] = "different"
            with self.subTest(key=key), self.assertRaises(ValueError):
                validate_budget_grid(rows)

    def test_invalid_stopping_counts_are_rejected(self):
        rows = deepcopy(self.data["observations"])
        rows[0]["final_call_counts"].update(hit_token_cap=25, eos_reached=-1)
        with self.assertRaises(ValueError):
            validate_budget_grid(rows)

    def test_changed_cases_are_rejected_before_publication(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            target = root / "evidence/nebula-output-budget"
            shutil.copytree(ROOT / "evidence/nebula-output-budget", target)
            (target / "cases.json").write_text("{}\n")

            with self.assertRaisesRegex(ValueError, "cases changed"):
                checked_budget_comparison(root)

    def test_selected_endings_are_bound_to_the_compared_summary_hashes(self):
        cases = read_json(ROOT / "evidence/nebula-output-budget/cases.json")
        hashes = {
            (row["group"], row["condition"], doc["document_id"]): doc["summary_sha256"]
            for row in self.data["observations"]
            for doc in row["per_document"]
        }
        for case in cases["cases"]:
            for result in case["outputs"]:
                key = result["group"], result["condition"], case["document_id"]
                self.assertEqual(result["summary_sha256"], hashes[key])
