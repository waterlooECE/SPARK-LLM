"""Check frozen sampling, input integrity and masking without inference."""

import copy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from spark_llm_summarization.artifacts import file_sha256
from spark_llm_summarization.measurement import quality_review
from spark_llm_summarization.measurement.quality_review import (
    prepare_quality_review,
    sample_reports,
)

from test_nebula_model_comparison import frozen_fixture


ROOT = Path(__file__).resolve().parents[2]


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value) + "\n")


class QualityReviewTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.protocol = json.loads(
            (ROOT / "configs/experiments/nebula/model-quality-review.json").read_text()
        )
        cohort_protocol = json.loads(
            (ROOT / "configs/experiments/nebula/model-comparison.json").read_text()
        )
        self.studies = {}
        for label, model in cohort_protocol["models"].items():
            self.studies[label] = frozen_fixture(self.root, label, model)

        self.protocol_path = self.root / "model-quality-review.json"
        write(self.protocol_path, self.protocol)
        cohort_protocol_path = self.root / "model-comparison.json"
        write(cohort_protocol_path, cohort_protocol)
        inputs = {str(cohort_protocol_path): file_sha256(cohort_protocol_path)}
        runs = []
        for model_index, (model, study) in enumerate(self.studies.items()):
            campaign = study / "input-shape"
            plan = json.loads((campaign / "plan.json").read_text())
            documents = json.loads((campaign / "inputs/workload.json").read_text())[
                "documents"
            ]
            for condition_index, condition in enumerate(plan["conditions"]):
                for repetition in (1, 2, 3):
                    run_id = f"r{repetition:03d}-{condition['id']}"
                    runs.append(
                        dict(
                            model=model,
                            condition_id=condition["id"],
                            run_id=run_id,
                            repetition=repetition,
                            attempt="attempt-0001",
                        )
                    )
                    if condition["id"] not in self.protocol["conditions"]:
                        continue

                    result = campaign / "attempts" / run_id / "attempt-0001/result"
                    summaries = [
                        dict(
                            document_id=row["document_id"],
                            summary=f"Saved statement {index}, variant {model_index}:{condition_index}.",
                        )
                        for index, row in enumerate(documents)
                    ]
                    corpus = [
                        dict(
                            document_id=row["document_id"],
                            source=row["source"],
                            text=f"source-{index}",
                            reference_summary=f"reference-{index}",
                        )
                        for index, row in enumerate(documents)
                    ]
                    payloads = {
                        "input-manifest.json": dict(documents=documents),
                        "summaries.json": summaries,
                        "corpus.json": corpus,
                        "accepted.json": dict(
                            success=True,
                            summaries={
                                row["document_id"]: hashlib.sha256(
                                    row["summary"].encode()
                                ).hexdigest()
                                for row in summaries
                            },
                        ),
                    }
                    for name, payload in payloads.items():
                        write(result / name, payload)
                        inputs[str(result / name)] = file_sha256(result / name)

        self.comparison = dict(
            state="comparison_ready",
            accepted_timings=66,
            runs=runs,
            input_sha256=inputs,
        )
        self.comparison_path = self.root / "comparison.json"
        write(self.comparison_path, self.comparison)
        self.output = self.root / "review"

    def prepare(self):
        return prepare_quality_review(
            self.comparison_path,
            self.studies["1.5B"],
            self.studies["7B"],
            self.output,
            protocol_path=self.protocol_path,
        )

    def result(self, repetition=1):
        return (
            self.studies["7B"]
            / f"input-shape/attempts/r{repetition:03d}-s2048-b1/attempt-0001/result"
        )

    def rebind(self, path):
        self.comparison["input_sha256"][str(path)] = file_sha256(path)
        write(self.comparison_path, self.comparison)

    def test_sampling_is_order_independent_and_balanced(self):
        documents = [
            dict(document_id=f"d{i}", source_token_count=100 + i // 2)
            for i in range(500)
        ]

        first = sample_reports(documents, self.protocol)
        second = sample_reports(list(reversed(documents)), self.protocol)

        self.assertEqual(first, second)
        self.assertEqual(len(first["reports"]), 30)
        self.assertEqual(sum(row["second_review"] for row in first["reports"]), 6)
        self.assertEqual(
            [row["population_count"] for row in first["strata"]], [166, 167, 167]
        )
        for stratum in first["strata"]:
            rows = [row for row in first["reports"] if row["stratum"] == stratum["id"]]
            self.assertEqual(len(rows), 10)
            self.assertEqual(sum(row["second_review"] for row in rows), 2)

    def test_freezes_before_loading_summaries_and_exports_unscored_packets(self):
        original = quality_review._load_cell

        def load_after_freeze(*args):
            freeze = json.loads((self.output / "freeze-receipt.json").read_text())
            self.assertFalse(freeze["summary_text_loaded"])
            self.assertTrue((self.output / "private/sample.json").is_file())
            return original(*args)

        with mock.patch.object(
            quality_review, "_load_cell", side_effect=load_after_freeze
        ):
            result = self.prepare()

        self.assertEqual(result["state"], "prepared_unscored")
        self.assertEqual(result["primary_cases"], 180)
        self.assertEqual(result["second_review_cases"], 36)
        self.assertEqual(result["ratings_completed"], 0)
        packet = json.loads((self.output / "reviewer-a/packet.json").read_text())
        for case in packet["cases"]:
            self.assertEqual(set(case), {"case_id", "report_id", "summary"})
        for report in packet["reports"].values():
            self.assertEqual(set(report), {"text", "reference"})

        source_packet = json.loads(
            (self.output / "source-anchors/packet.json").read_text()
        )
        self.assertNotIn("cases", source_packet)
        self.assertNotIn("summary", json.dumps(source_packet))
        self.assertEqual(set(packet["reports"]), set(source_packet["reports"]))
        self.assertEqual(
            len(json.loads((self.output / "private/answer-key.json").read_text())), 180
        )

    def test_rejects_changed_accepted_file(self):
        path = self.result() / "accepted.json"
        path.write_text(path.read_text() + " ")

        with self.assertRaisesRegex(ValueError, "retained comparison"):
            self.prepare()

        self.assertFalse((self.output / "status.json").exists())
        self.assertTrue((self.output / "failure.json").exists())

    def test_rejects_repetition_text_changes_even_if_each_is_accepted(self):
        result = self.result(repetition=2)
        path = result / "summaries.json"
        summaries = json.loads(path.read_text())
        for row in summaries:
            row["summary"] += " Changed."
        write(path, summaries)
        self.rebind(path)
        accepted_path = result / "accepted.json"
        accepted = json.loads(accepted_path.read_text())
        accepted["summaries"] = {
            row["document_id"]: hashlib.sha256(row["summary"].encode()).hexdigest()
            for row in summaries
        }
        write(accepted_path, accepted)
        self.rebind(accepted_path)

        with self.assertRaisesRegex(ValueError, "repetitions contain different"):
            self.prepare()

    def test_rejects_unbound_source_text(self):
        path = self.result() / "corpus.json"
        corpus = json.loads(path.read_text())
        corpus[0]["text"] = "Changed source"
        write(path, corpus)
        self.rebind(path)

        with self.assertRaisesRegex(ValueError, "source/reference checksum"):
            self.prepare()

    def test_preserves_inputs_and_refuses_existing_destination(self):
        before = copy.deepcopy(self.comparison["input_sha256"])
        self.prepare()

        self.assertEqual(before, {name: file_sha256(Path(name)) for name in before})
        with self.assertRaisesRegex(ValueError, "already exists"):
            self.prepare()


if __name__ == "__main__":
    unittest.main()
