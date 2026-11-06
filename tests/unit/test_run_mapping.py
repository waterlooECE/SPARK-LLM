"""Uploaded indexes preserve shared observations and separate campaign identities."""

from collections import Counter
import csv
import io
import unittest

from spark_llm_summarization.experiments.catalog import load_catalog
from spark_llm_summarization.experiments.run_mapping import experiment_run_map
from tests.fixtures.campaigns import ROOT
from tests.fixtures.run_programme import RunProgrammeFixture


class RunMappingTests(RunProgrammeFixture, unittest.TestCase):
    def rows(self, plan, **options):
        options.setdefault(
            "read", lambda name: (self.root / "shared" / name).read_bytes()
        )
        return list(
            csv.DictReader(io.StringIO(experiment_run_map(plan, **options).decode()))
        )

    def test_shared_runs_have_multiple_memberships_but_one_physical_identity(self):
        self.programme()
        plan = self.prepare_programme()

        rows = self.rows(plan)

        self.assertEqual(len(rows), 12)
        self.assertEqual(len({row["run_id"] for row in rows}), 9)
        shared = [row for row in rows if row["shared"] == "True"]
        self.assertEqual(len(shared), 6)
        self.assertEqual({row["experiment_number"] for row in shared}, {"1", "2"})
        self.assertEqual(len({row["run_directory"] for row in shared}), 3)
        for row in rows:
            self.assertEqual(row["campaign_id"], plan["campaign_id"])
            self.assertEqual(row["mapping_source"], "frozen_programme")
            self.assertNotIn("complete_job_seconds", row)

    def test_standalone_number_is_explicit_and_does_not_change_the_frozen_plan(self):
        directory, plan = self.freeze(purpose="benchmark")
        original = (directory / "plan.json").read_bytes()

        for number in (4, 9):
            with self.subTest(number=number):
                rows = self.rows(plan, experiment_number=number)
                self.assertEqual(len(rows), len(plan["order"]))
                self.assertEqual(
                    {row["experiment_number"] for row in rows}, {str(number)}
                )
                self.assertEqual({row["shared"] for row in rows}, {"False"})
                self.assertEqual(
                    {row["mapping_source"] for row in rows}, {"controller_declaration"}
                )

        self.assertEqual((directory / "plan.json").read_bytes(), original)

    def test_map_preserves_frozen_order_and_unmeasured_repetitions(self):
        _, plan = self.freeze(purpose="benchmark")

        rows = self.rows(plan)

        self.assertEqual(
            [row["run_id"] for row in rows], [run["run_id"] for run in plan["order"]]
        )
        self.assertEqual(
            Counter(row["repetition"] for row in rows), {"1": 4, "2": 4, "3": 4}
        )
        self.assertEqual({row["experiment_number"] for row in rows}, {""})
        self.assertEqual({row["mapping_source"] for row in rows}, {"campaign_only"})
        self.assertTrue(all("state" not in row for row in rows))

    def test_frozen_scopes_cannot_be_overridden_by_a_controller_number(self):
        self.programme()
        plan = self.prepare_programme()

        with self.assertRaisesRegex(ValueError, "already declare"):
            self.rows(plan, experiment_number=9)

    def test_changed_programme_is_rejected_before_mapping_publication(self):
        self.programme()
        plan = self.prepare_programme()

        with self.assertRaisesRegex(ValueError, "Frozen experiment scopes changed"):
            self.rows(plan, read=lambda name: b"changed programme")

    def test_registered_af_and_nebula_have_distinct_explicit_study_numbers(self):
        catalog = load_catalog(ROOT)

        self.assertEqual(catalog["af"].experiment_number, 4)
        self.assertEqual(catalog["nebula-input-shape"].experiment_number, 9)
        self.assertIsNone(catalog["large-shared"].experiment_number)


if __name__ == "__main__":
    unittest.main()
