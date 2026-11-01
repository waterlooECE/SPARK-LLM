"""Campaign export checks using shared CPU fixtures."""

import csv
import importlib.util
import shutil
import unittest
from unittest.mock import patch

from spark_llm_summarization.artifacts import json_bytes, read_json
from spark_llm_summarization.experiments.analysis import report_campaign
from spark_llm_summarization.experiments.runner import (
    attempts_for,
    campaign_lock,
)
from tests.fixtures.campaigns import CampaignFixture


class CampaignExportsTests(CampaignFixture, unittest.TestCase):
    def test_chunk_size_grid_freezes_and_reports_from_exact_coverage_traces(self):
        conditions = [
            dict(
                id=f"s{size}-b{width}",
                manifest=str(self.calibration),
                partition_policy="token_balanced",
                chunk_source_tokens=size,
                chunk_width=width,
            )
            for size in (2, 4, 8)
            for width in (1, 2)
        ]
        comparison = dict(
            id="sizes",
            kind="chunk_size_batching",
            conditions=[row["id"] for row in conditions],
        )
        directory, plan = self.freeze(
            repetitions=1, conditions=conditions, comparisons=[comparison]
        )

        self.assertEqual(
            len({row["assignments_sha256"] for row in plan["conditions"]}), 1
        )
        self.assertEqual(
            [
                read_json(directory / row["config"])["chunking"]["max_source_tokens"]
                for row in plan["conditions"]
            ],
            [2, 2, 4, 4, 8, 8],
        )
        self.assertFalse(
            report_campaign(directory)["chunk_size_batching"][0]["complete"]
        )
        self.assertEqual(self.execute(directory, executor=self.successful_executor), 6)
        report = report_campaign(directory)

        self.assertTrue(report["complete"])
        groups = report["chunk_size_batching"][0]

        self.assertTrue(groups["complete"])
        pairs = [item["repetitions"][0] for item in groups["batching_by_chunk_size"]]

        self.assertEqual(
            [pair["baseline"]["work"]["chunk_calls"] for pair in pairs], [7, 4, 2]
        )
        self.assertEqual(
            [pair["baseline"]["work"].get("merge_calls", 0) for pair in pairs],
            [5, 2, 0],
        )
        self.assertEqual(pairs[0]["candidate"]["achieved_max_chunk_width"], 2)
        self.assertTrue(all(pair["processing_graph_equal"] for pair in pairs))
        self.assertFalse(
            groups["chunk_size_effects"][0]["repetitions"][0]["processing_graph_equal"]
        )
        self.assertEqual(report_campaign(directory), report)

    @unittest.skipUnless(
        importlib.util.find_spec("matplotlib"),
        "Install the analysis extra for figure checks",
    )
    def test_export_revalidates_tables_and_figures_and_reproduces_after_campaign_relocation(
        self,
    ):
        from spark_llm_summarization.artifacts import file_sha256
        from spark_llm_summarization.experiments.bundles import result_file_signatures
        from spark_llm_summarization.experiments.exports import export_campaign

        directory, _ = self.freeze()
        self.execute(directory, executor=self.successful_executor)
        before = {
            name: file_sha256(directory / name)
            for name in result_file_signatures(directory)
        }
        first = self.root / "export-one"
        provenance = export_campaign(directory, first)

        self.assertTrue(provenance["complete"])

        with (first / "tables/conditions.csv").open() as stream:
            conditions = {row["condition_id"]: row for row in csv.DictReader(stream)}

        self.assertEqual(
            conditions["token_balanced-p2"]["complete_job_seconds_median"], "5"
        )
        self.assertEqual(conditions["token_balanced-p2"]["completed_repetitions"], "3")
        data = read_json(first / "plot-data.json")
        scaling = [
            point
            for point in data["comparisons"]
            if point["kind"] == "strong_scaling"
            and point["series"] == "token_balanced"
            and point["level"] == 2
            and point["metric"] == "speedup"
        ]

        self.assertEqual(scaling[0]["statistics"]["median"], 2)
        self.assertEqual(len(scaling[0]["observations"]), 3)
        self.assertIn(
            "Calibration (not benchmark)", (first / "tables/conditions.tex").read_text()
        )
        after = {
            name: file_sha256(directory / name)
            for name in result_file_signatures(directory)
        }

        self.assertEqual(before, after)
        relocated = self.root / "relocated-campaign"
        shutil.copytree(directory, relocated)
        second = self.root / "export-two"
        repeated = export_campaign(relocated, second)

        self.assertEqual(repeated, provenance)

        for name in provenance["output_files"]:
            self.assertEqual(
                (first / name).read_bytes(), (second / name).read_bytes(), name
            )

        pngs = sorted((first / "figures").glob("*.png"))

        self.assertTrue(pngs)
        from PIL import Image

        with Image.open(pngs[0]) as image:
            self.assertGreater(image.width, 500)
            self.assertGreater(image.height, 300)
            self.assertGreater(len(image.getcolors(image.width * image.height)), 10)

    @unittest.skipUnless(
        importlib.util.find_spec("matplotlib"),
        "Install the analysis extra for figure checks",
    )
    def test_export_ignores_stale_reports_and_omits_invalid_run_numbers_and_contrasts(
        self,
    ):
        from spark_llm_summarization.experiments.exports import export_campaign

        directory, plan = self.freeze(repetitions=1)
        self.execute(directory, executor=self.successful_executor)
        run = next(
            row for row in plan["order"] if row["condition_id"] == "equal_count-p1"
        )
        result = attempts_for(directory, run["run_id"])[0] / "result"
        metrics = read_json(result / "metrics.json")
        metrics["complete_job_seconds"] = 0.001
        (result / "metrics.json").write_bytes(json_bytes(metrics))
        (directory / "reports").mkdir()
        (directory / "reports/summary.json").write_text('{"invented_performance":123}')
        output = self.root / "export-invalid"
        provenance = export_campaign(directory, output)

        self.assertFalse(provenance["complete"])

        with (output / "tables/runs.csv").open() as stream:
            rows = {row["condition_id"]: row for row in csv.DictReader(stream)}

        self.assertEqual(rows["equal_count-p1"]["state"], "invalid")
        self.assertEqual(rows["equal_count-p1"]["complete_job_seconds"], "")
        data = read_json(output / "plot-data.json")
        invalid_points = [
            point
            for point in data["comparisons"]
            if point["kind"] == "strong_scaling" and point["series"] == "equal_count"
        ]

        self.assertTrue(invalid_points)
        self.assertTrue(
            all(
                point["statistics"]["n"] == 0 and point["statistics"]["median"] is None
                for point in invalid_points
            )
        )
        self.assertIn("INCOMPLETE", (output / "tables/conditions.tex").read_text())
        self.assertNotIn(
            "invented_performance", (output / "campaign-summary.json").read_text()
        )

    def test_export_rejects_overwrites_active_runners_and_evidence_changes_before_publication(
        self,
    ):
        from spark_llm_summarization.experiments.exports import export_campaign

        directory, _ = self.freeze(repetitions=1)
        self.execute(directory, executor=self.successful_executor)

        with self.assertRaises(ValueError):
            export_campaign(directory, directory / "export")

        existing = self.root / "existing-export"
        existing.mkdir()

        with self.assertRaises(FileExistsError):
            export_campaign(directory, existing)

        output = self.root / "failed-export"

        with campaign_lock(directory), self.assertRaises(RuntimeError):
            export_campaign(directory, output)

        def changed_inputs(data, destination):
            (directory / "unexpected-evidence.txt").write_text(
                "changed during rendering"
            )

            return []

        with patch(
            "spark_llm_summarization.experiments.exports.render_figures",
            side_effect=changed_inputs,
        ):
            with self.assertRaisesRegex(ValueError, "evidence changed"):
                export_campaign(directory, output)

        self.assertFalse(output.exists())

    def test_execution_policy_group_freezes_and_exports_missing_pairs_offline(self):
        from spark_llm_summarization.experiments.exports import export_campaign

        conditions = [
            dict(
                id=mode,
                manifest=str(self.calibration),
                gpu_workers=1,
                partitions=3,
                partition_policy="equal_count",
                scheduling_mode=mode,
            )
            for mode in ("document_owned", "independent_chunks")
        ]
        comparisons = [
            dict(
                id="execution",
                kind="execution_policy",
                conditions=[condition["id"] for condition in conditions],
            )
        ]

        directory, plan = self.freeze(
            repetitions=1, conditions=conditions, comparisons=comparisons
        )
        self.assertEqual(plan["comparisons"], comparisons)
        self.assertEqual(
            len({row["assignments_sha256"] for row in plan["conditions"]}), 1
        )
        self.assertEqual(len({row["pair_key"] for row in plan["conditions"]}), 2)

        output = self.root / "execution-export"
        provenance = export_campaign(directory, output)
        report = read_json(output / "campaign-summary.json")
        group = report["execution_policy_comparisons"][0]

        self.assertFalse(provenance["complete"])
        self.assertEqual(group["completed_repetitions"], 0)
        self.assertEqual(len(group["incomplete_repetitions"]), 1)
        self.assertEqual(group["seconds_saved"]["n"], 0)
        self.assertTrue((output / "tables/execution-policy-pairs.csv").is_file())


if __name__ == "__main__":
    unittest.main()
