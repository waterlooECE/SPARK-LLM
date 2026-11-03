"""Offline work context stays tied to accepted evidence and planned conditions."""

import csv
import unittest
from unittest.mock import patch

from spark_llm_summarization.artifacts import json_bytes, read_json
from spark_llm_summarization.experiments.bundles import result_file_signatures
from spark_llm_summarization.experiments.exports import export_campaign
from spark_llm_summarization.experiments.runner import attempts_for
from tests.fixtures.campaigns import CampaignFixture


class WorkAwareExportTests(CampaignFixture, unittest.TestCase):
    def export_without_figures(self, campaign, name):
        output = self.root / name
        with patch(
            "spark_llm_summarization.experiments.exports.render_figures",
            return_value=[],
        ):
            provenance = export_campaign(campaign, output)

        return output, provenance

    def read_work_rows(self, output):
        with (output / "tables/work-aware.csv").open() as stream:
            return {row["run_id"]: row for row in csv.DictReader(stream)}

    def test_changed_graph_work_and_batch_filling_accompany_complete_job_rates(self):
        conditions = [
            dict(
                id=identifier,
                manifest=str(self.calibration),
                gpu_workers=1,
                partitions=1,
                partition_policy="token_balanced",
                chunk_source_tokens=size,
                chunk_width=width,
            )
            for identifier, size, width in (
                ("short-scalar", 2, 1),
                ("short-batched", 2, 2),
                ("long-scalar", 16, 1),
            )
        ]
        campaign, _ = self.freeze(repetitions=1, conditions=conditions)
        self.execute(campaign, executor=self.successful_executor)
        before = result_file_signatures(campaign)

        output, provenance = self.export_without_figures(campaign, "work-export")

        self.assertEqual(result_file_signatures(campaign), before)
        self.assertTrue(provenance["complete"])
        rows = self.read_work_rows(output)
        short = rows["r001-short-scalar"]
        batched = rows["r001-short-batched"]
        long = rows["r001-long-scalar"]
        self.assertEqual(short["work_chunk_calls"], "7")
        self.assertEqual(short["work_merge_calls"], "5")
        self.assertEqual(long["work_chunk_calls"], "2")
        self.assertEqual(long["work_merge_calls"], "0")
        self.assertEqual(long["merge_generated_tokens"], "0")
        self.assertEqual(float(short["mean_chunk_batch_width"]), 1)
        self.assertGreater(float(batched["mean_chunk_batch_width"]), 1)
        self.assertLess(float(batched["mean_chunk_batch_width"]), 2)
        for row in rows.values():
            self.assertAlmostEqual(
                float(row["generated_tokens_per_second"]),
                int(row["work_generated_tokens"]) / float(row["complete_job_seconds"]),
            )
            self.assertEqual(
                int(row["work_generated_tokens"]),
                int(row["chunk_generated_tokens"]) + int(row["merge_generated_tokens"]),
            )

        definitions = read_json(output / "metric-definitions.json")["metrics"]
        self.assertIn("complete-job", definitions["generated_tokens_per_second"])
        self.assertIn(
            "summed", definitions["chunk_generated_tokens_per_generation_second"]
        )
        self.assertIn("metric-definitions.json", provenance["output_files"])
        self.assertIn("tables/work-aware.csv", provenance["output_files"])
        data = read_json(output / "plot-data.json")
        for condition in data["conditions"]:
            self.assertEqual(
                condition["work_aware_statistics"]["work_generated_tokens"]["n"], 1
            )

    def test_pending_and_invalid_runs_keep_blank_work_rates_and_zero_observations(self):
        campaign, plan = self.freeze(repetitions=1)
        self.execute(campaign, executor=self.successful_executor, max_runs=1)
        completed = plan["order"][0]
        result = attempts_for(campaign, completed["run_id"])[0] / "result"
        metrics = read_json(result / "metrics.json")
        metrics["work"]["generated_tokens"] += 100
        (result / "metrics.json").write_bytes(json_bytes(metrics))

        output, provenance = self.export_without_figures(campaign, "invalid-export")

        self.assertFalse(provenance["complete"])
        rows = self.read_work_rows(output)
        self.assertEqual(rows[completed["run_id"]]["state"], "invalid")
        self.assertEqual(sum(row["state"] == "pending" for row in rows.values()), 3)
        for row in rows.values():
            self.assertEqual(row["generated_tokens_per_second"], "")
            self.assertEqual(row["mean_chunk_batch_width"], "")
            self.assertEqual(row["pytorch_peak_reserved_bytes"], "")

        data = read_json(output / "plot-data.json")
        for condition in data["conditions"]:
            for stats in condition["work_aware_statistics"].values():
                self.assertEqual(stats["n"], 0)
                self.assertIsNone(stats["median"])


if __name__ == "__main__":
    unittest.main()
