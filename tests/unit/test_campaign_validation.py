"""Campaign validation checks using shared CPU fixtures."""

import json
import unittest
from pathlib import Path

from spark_llm_summarization.artifacts import json_bytes, read_json, write_new
from spark_llm_summarization.experiments.analysis import report_campaign
from spark_llm_summarization.experiments.runner import (
    attempts_for,
)
from tests.fixtures.campaigns import CampaignFixture


class CampaignValidationTests(CampaignFixture, unittest.TestCase):
    def test_published_attempt_records_cannot_replace_earlier_measurements(self):
        path = self.root / "status.json"
        write_new(path, dict(success=False, error="original failure"))
        before = path.read_bytes()

        with self.assertRaises(FileExistsError):
            write_new(path, dict(success=True))

        self.assertEqual(path.read_bytes(), before)
        self.assertEqual(list(self.root.glob(".status.json-*")), [])

    def test_reports_reject_changed_metrics_timing_quality_and_missing_raw_calls(self):
        for corruption in ("duration", "timing", "tokens", "quality", "raw_calls"):
            with self.subTest(corruption=corruption):
                directory, plan = self.freeze(repetitions=1, name="audit-" + corruption)
                self.execute(directory, executor=self.successful_executor)
                result = (
                    attempts_for(directory, plan["order"][0]["run_id"])[-1] / "result"
                )
                metrics = read_json(result / "metrics.json")

                if corruption in ("duration", "timing"):
                    metrics["complete_job_seconds"] = 0.001
                    (result / "metrics.json").write_bytes(json_bytes(metrics))

                    if corruption == "timing":
                        timing = read_json(result / "timing.json")
                        timing["complete_job_seconds"] = 0.001
                        (result / "timing.json").write_bytes(json_bytes(timing))
                elif corruption == "tokens":
                    metrics["work"]["generated_tokens"] = 1
                    (result / "metrics.json").write_bytes(json_bytes(metrics))
                elif corruption == "quality":
                    quality = read_json(result / "quality.json")
                    quality["mean"]["fmeasure"] = 1.0
                    (result / "quality.json").write_bytes(json_bytes(quality))
                else:
                    for path in (result / "raw/traces").glob("*.jsonl"):
                        rows = [
                            json.loads(line) for line in path.read_text().splitlines()
                        ]
                        path.write_text(
                            "".join(
                                json.dumps(row) + "\n"
                                for row in rows
                                if row["event"] != "call_completed"
                            )
                        )

                report = report_campaign(directory)

                self.assertFalse(report["complete"])
                self.assertEqual(report["run_states"], dict(invalid=1, success=3))
                invalid = next(
                    row for row in report["runs"] if row["state"] == "invalid"
                )

                self.assertNotIn("complete_job_seconds", invalid)
                original = (result / "metrics.json").read_bytes()
                original_status = (result.parent / "status.json").read_bytes()

                self.assertEqual(
                    self.execute(
                        directory,
                        retry_incomplete=True,
                        executor=self.successful_executor,
                    ),
                    1,
                )
                self.assertTrue(report_campaign(directory)["complete"])
                self.assertEqual((result / "metrics.json").read_bytes(), original)
                self.assertEqual(
                    (result.parent / "status.json").read_bytes(), original_status
                )
                retried = attempts_for(directory, plan["order"][0]["run_id"])[-1]
                failure = read_json(retried / "request.json")[
                    "previous_attempt_revalidation_failure"
                ]

                self.assertEqual(failure["attempt"], result.parent.name)
                self.assertEqual(failure["error"], invalid["error"])
                self.assertEqual(failure["error_type"], "ValueError")

    def test_missing_acceptance_or_changed_source_is_failure_even_with_zero_exit(self):
        for corruption in ("marker", "source", "assignment"):
            with self.subTest(corruption=corruption):
                directory, plan = self.freeze(
                    repetitions=1, name="corrupt-" + corruption
                )

                def incomplete(command, **kwargs):
                    self.successful_executor(command, **kwargs)
                    result = Path(command[command.index("--output") + 1])

                    if corruption == "marker":
                        (result / "analysis-complete.json").unlink()
                    elif corruption == "source":
                        (result / "source-hashes.json").write_text("{}")
                    else:
                        (result / "assignments.json").write_text("{}")

                    return 0

                self.execute(directory, executor=incomplete)
                report = report_campaign(directory)

                self.assertEqual(report["run_states"]["failed"], 1)
                self.assertEqual(report["run_states"]["pending"], 3)
                self.assertEqual(
                    report["conditions"][plan["order"][0]["condition_id"]][
                        "completed_repetitions"
                    ],
                    0,
                )


if __name__ == "__main__":
    unittest.main()
