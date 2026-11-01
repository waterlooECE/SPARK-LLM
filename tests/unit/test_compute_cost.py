from copy import deepcopy
import json
from pathlib import Path
import tempfile
import unittest

from spark_llm_summarization.artifacts import fingerprint, read_json
from spark_llm_summarization.config import load_config
from spark_llm_summarization.data.workloads import workload_statistics
from spark_llm_summarization.experiments.compute_cost import (
    fit_cost_model,
    screen_cost_model,
    split_calibration,
)
from tests.fixtures.compute_runs import calibration_run


ROOT = Path(__file__).resolve().parents[2]


class ComputeCostTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.config = load_config(ROOT / "configs/default.toml")
        self.config["execution"]["gpu_workers"] = 1
        self.config["chunking"]["max_source_tokens"] = 4
        self.fit = calibration_run(
            self.root / "fit", self.config, [("fit-a", 5), ("fit-b", 11)]
        )
        self.validation = calibration_run(
            self.root / "validation", self.config, [("held-a", 8), ("held-b", 12)]
        )
        self.model = fit_cost_model([self.fit])
        self.target = deepcopy(read_json(self.fit / "input-manifest.json"))
        self.target["profile"] = "high"
        self.target["documents"] = [
            dict(
                document_id=f"evaluation-{i}",
                source="GAO",
                source_token_count=count,
                text_sha256=fingerprint(f"eval-{i}"),
                reference_sha256=fingerprint(f"reference-{i}"),
            )
            for i, count in enumerate((4, 5, 8, 9, 12, 13))
        ]
        self.target["selection"].update(
            evaluation_document_count=6, source_quotas=dict(GAO=6, CRS=0)
        )
        self.target["statistics"] = workload_statistics(self.target["documents"])

    def screen(self, model=None, validation=None, target=None, partitions=3):
        return screen_cost_model(
            model or self.model,
            [validation or self.validation],
            [target or self.target],
            partition_count=partitions,
        )

    def test_fits_known_stage_costs_and_uses_a_separate_token_baseline(self):
        weights = self.model["coefficients"]

        self.assertEqual(weights["chunk_seconds_per_call"], 2)
        self.assertEqual(weights["merge_seconds_per_call"], 5)
        self.assertEqual(weights["source_seconds_per_token"], 25 / 16)
        self.assertEqual(
            self.model["model_sha256"],
            fingerprint(
                {
                    key: value
                    for key, value in self.model.items()
                    if key != "model_sha256"
                }
            ),
        )

    def test_held_out_prediction_and_source_only_placement_are_distinct_evidence(self):
        before = deepcopy(self.model)
        report = self.screen()

        self.assertEqual(self.model, before)
        self.assertTrue(report["held_out_mae_improves"])
        self.assertEqual(
            report["prediction_errors"]["compute"]["mean_absolute_seconds"], 0
        )
        self.assertGreater(
            report["prediction_errors"]["token"]["mean_absolute_seconds"], 0
        )
        self.assertFalse(report["production_policy_enabled"])
        target = report["targets"][0]

        self.assertFalse(target["same_groups_as_token_balanced"])
        features = {row["document_id"]: row for row in target["features"]}

        self.assertEqual(features["evaluation-0"]["merge_calls"], 0)
        self.assertEqual(features["evaluation-5"]["merge_calls"], 3)

        for placement in target["placements"].values():
            self.assertEqual(sum(placement["source_tokens_per_partition"]), 51)
            self.assertEqual(sum(placement["predicted_partition_seconds"]), 75)

    def test_identical_partition_groups_are_recognized_and_negative_errors_are_retained(
        self,
    ):
        report = self.screen(partitions=1)

        self.assertTrue(report["targets"][0]["same_groups_as_token_balanced"])

        other = calibration_run(
            self.root / "other",
            self.config,
            [("new-a", 8), ("new-b", 12)],
            chunk_seconds=6,
            merge_seconds=0.5,
        )
        report = self.screen(validation=other)

        self.assertFalse(report["held_out_mae_improves"])
        self.assertEqual(self.model["coefficients"]["merge_seconds_per_call"], 5)

    def test_overlap_by_id_or_text_and_changed_controls_are_rejected(self):
        with self.assertRaisesRegex(ValueError, "overlaps"):
            self.screen(validation=self.fit)

        target = deepcopy(self.target)
        target["documents"][0]["text_sha256"] = self.model["training_examples"][0][
            "text_sha256"
        ]

        with self.assertRaisesRegex(ValueError, "overlaps"):
            self.screen(target=target)

        changed = deepcopy(self.config)
        changed["prompts"]["chunk"] += " changed"
        other = calibration_run(
            self.root / "controls", changed, [("new-a", 8), ("new-b", 12)]
        )

        with self.assertRaisesRegex(ValueError, "controls"):
            self.screen(validation=other)

    def test_failed_batched_evaluation_and_changed_evidence_are_rejected(self):
        for marker in ("failure.json", "analysis-failure.json"):
            path = self.fit / marker
            path.write_text("{}")

            with self.assertRaises(ValueError):
                fit_cost_model([self.fit])

            path.unlink()

        config = deepcopy(self.config)
        config["batching"]["chunk_width"] = 2
        other = calibration_run(
            self.root / "batched", config, [("other-a", 8), ("other-b", 12)]
        )

        with self.assertRaisesRegex(ValueError, "scalar"):
            fit_cost_model([other])

        changed = deepcopy(self.model)
        changed["coefficients"]["chunk_seconds_per_call"] = 0.001

        with self.assertRaisesRegex(ValueError, "changed"):
            self.screen(model=changed)

        manifest = read_json(self.fit / "input-manifest.json")
        manifest["profile"] = "high"
        (self.fit / "input-manifest.json").write_text(json.dumps(manifest))

        with self.assertRaisesRegex(ValueError, "calibration"):
            fit_cost_model([self.fit])

    def test_missing_merge_cost_duplicates_wrong_roles_and_changed_source_are_rejected(
        self,
    ):
        simple = calibration_run(
            self.root / "simple", self.config, [("one", 1), ("two", 2)]
        )

        with self.assertRaisesRegex(ValueError, "merge calls"):
            fit_cost_model([simple])

        with self.assertRaisesRegex(ValueError, "Duplicate"):
            fit_cost_model([self.fit, self.fit])

        manifest = read_json(self.fit / "input-manifest.json")
        manifest["compute_cost_split"] = dict(role="validation")
        (self.fit / "input-manifest.json").write_text(json.dumps(manifest))

        with self.assertRaisesRegex(ValueError, "validation calibration split"):
            fit_cost_model([self.fit])

        del manifest["compute_cost_split"]
        (self.fit / "input-manifest.json").write_text(json.dumps(manifest))
        (self.fit / "source/src/fixture_backend.py").write_text("changed")

        with self.assertRaisesRegex(ValueError, "snapshot changed"):
            fit_cost_model([self.fit])

    def test_calibration_split_is_repeatable_disjoint_and_preserves_source_records(
        self,
    ):
        parent = deepcopy(self.target)
        parent["profile"] = "calibration"
        parent["selection"]["calibration_document_count"] = len(parent["documents"])
        split = split_calibration(parent, fit_documents=3)

        self.assertEqual(split, split_calibration(parent, fit_documents=3))
        self.assertNotEqual(split, split_calibration(parent, fit_documents=3, seed=7))
        self.assertEqual(
            sorted(
                split["fit"]["documents"] + split["validation"]["documents"],
                key=lambda row: row["document_id"],
            ),
            sorted(parent["documents"], key=lambda row: row["document_id"]),
        )
        self.assertFalse(
            {row["text_sha256"] for row in split["fit"]["documents"]}
            & {row["text_sha256"] for row in split["validation"]["documents"]}
        )

        with self.assertRaises(ValueError):
            split_calibration(parent, fit_documents=5)


if __name__ == "__main__":
    unittest.main()
