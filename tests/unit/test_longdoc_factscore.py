"""Exercise saved-input provenance, paired selection and honest scoring failures."""

import json
from pathlib import Path
import tempfile
import unittest

from spark_llm_summarization.artifacts import file_sha256
from spark_llm_summarization.measurement.longdoc_assets import text_sha256
from spark_llm_summarization.measurement.longdoc_backend import _AuditedEncoder
from spark_llm_summarization.measurement.longdoc_factscore import (
    prepare_pilot,
    score_pilot,
)


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value))


def saved_campaign(root):
    campaign = root / "campaign"
    runs = [
        dict(run_id="r1-a", condition_id="a", repetition=1),
        dict(run_id="r2-a", condition_id="a", repetition=2),
        dict(run_id="r1-b", condition_id="b", repetition=1),
    ]
    write_json(campaign / "plan.json", dict(campaign_id="fixture", order=runs))
    for run in runs:
        result = campaign / "attempts" / run["run_id"] / "attempt-0001/result"
        documents = [
            dict(document_id=name, text=f"Source {name}.", reference_summary=name)
            for name in ("one", "two")
        ]
        summaries = [
            dict(document_id=name, summary=f"Summary {name}.")
            for name in ("one", "two")
        ]
        if run["condition_id"] == "b":
            summaries[0]["summary"] = "Changed summary."

        write_json(result / "corpus.json", documents)
        write_json(result / "summaries.json", summaries)
        write_json(
            result / "accepted.json",
            dict(
                success=True,
                summaries={
                    row["document_id"]: text_sha256(row["summary"])
                    for row in summaries
                },
            ),
        )
        write_json(
            result / "input-manifest.json",
            dict(documents=[
                dict(
                    document_id=row["document_id"],
                    text_sha256=text_sha256(row["text"]),
                    reference_sha256=text_sha256(row["reference_summary"]),
                )
                for row in documents
            ]),
        )
    return campaign


class FixtureBackend:
    def __init__(self, fault=None):
        self.fault = fault
        self.calls = []

    def metadata(self):
        return {"fixture": True}

    def score(self, source, summary):
        self.calls.append((source, summary))
        if summary == "Changed summary.":
            if self.fault == "exit":
                raise SystemExit(0)
            if self.fault == "nan":
                return {"score": float("nan")}
        return dict(
            score=-2.0,
            has_truncation=True,
            truncation={"source_embedding_sentences": 1},
            audit={"fixture": True},
        )


class LongDocPilotTests(unittest.TestCase):
    def test_deduplicates_scores_but_keeps_every_run_document_membership(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            campaign = saved_campaign(root)
            original = {str(p): file_sha256(p) for p in campaign.rglob("*.json")}
            prepare_pilot(
                campaign, root / "prepared", ["r1-a", "r2-a", "r1-b"],
                document_ids=["one", "two"],
            )
            backend = FixtureBackend()

            report = score_pilot(
                root / "prepared/inputs.json", root / "scores", lambda: backend
            )

            self.assertTrue(report["complete"])
            self.assertEqual(report["requested_pairs"], 6)
            self.assertEqual(report["scored_unique_outputs"], 3)
            self.assertEqual(len(backend.calls), 3)
            records = [
                json.loads(line)
                for line in (root / "scores/scores.jsonl").read_text().splitlines()
            ]
            self.assertTrue(all(row["has_truncation"] for row in records))
            self.assertEqual(
                original, {str(p): file_sha256(p) for p in campaign.rglob("*.json")}
            )

    def test_zero_exit_and_nonfinite_scores_remain_failed_observations(self):
        for fault in ("exit", "nan"):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                campaign = saved_campaign(root)
                prepare_pilot(
                    campaign, root / "prepared", ["r1-a", "r1-b"],
                    document_ids=["one", "two"],
                )

                report = score_pilot(
                    root / "prepared/inputs.json", root / "scores",
                    lambda: FixtureBackend(fault),
                )

                self.assertFalse(report["complete"])
                self.assertEqual(report["failed_unique_outputs"], 1)
                self.assertEqual(report["conditions"][1]["requested_pairs"], 2)
                self.assertEqual(report["conditions"][1]["scored_pairs"], 1)
                self.assertIsNone(report["conditions"][1]["mean_score"])

    def test_initialization_failure_creates_an_incomplete_report(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            campaign = saved_campaign(root)
            prepare_pilot(campaign, root / "prepared", ["r1-a"], sample_count=1)

            def failed_setup():
                raise RuntimeError("Model unavailable")

            report = score_pilot(
                root / "prepared/inputs.json", root / "scores", failed_setup
            )

            self.assertFalse(report["complete"])
            self.assertEqual(report["scored_unique_outputs"], 0)
            self.assertEqual(report["setup_error"]["message"], "Model unavailable")

    def test_changed_input_packet_during_scoring_cannot_receive_a_completed_report(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            campaign = saved_campaign(root)
            prepare_pilot(campaign, root / "prepared", ["r1-a"], sample_count=1)
            inputs = root / "prepared/inputs.json"

            class ChangedPacketBackend(FixtureBackend):
                def score(self, source, summary):
                    inputs.write_text(inputs.read_text() + "\n")
                    return super().score(source, summary)

            with self.assertRaisesRegex(ValueError, "input changed"):
                score_pilot(inputs, root / "scores", ChangedPacketBackend)

            self.assertFalse((root / "scores/report.json").exists())
            self.assertTrue((root / "scores/backend.json").exists())
            self.assertTrue((root / "scores/scores.jsonl").exists())

    def test_rejects_tampered_original_or_prepared_summary_before_loading_models(self):
        for changed in ("original", "prepared"):
            with self.subTest(changed=changed), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                campaign = saved_campaign(root)
                packet = prepare_pilot(
                    campaign, root / "prepared", ["r1-a"], sample_count=1
                )
                if changed == "original":
                    path = next(
                        Path(name) for name in packet["input_files"]
                        if name.endswith("/summaries.json")
                    )
                    path.write_text("[]")
                else:
                    packet["cases"][0]["summary"] = "Tampered text."
                    write_json(root / "prepared/inputs.json", packet)

                with self.assertRaisesRegex(ValueError, "changed"):
                    score_pilot(
                        root / "prepared/inputs.json", root / "scores", FixtureBackend
                    )
                self.assertFalse((root / "scores").exists())

    def test_rejects_running_campaign_and_output_under_retained_evidence(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            campaign = saved_campaign(root)
            with self.assertRaisesRegex(ValueError, "outside"):
                prepare_pilot(campaign, campaign / "new", ["r1-a"], sample_count=1)

            write_json(campaign / "status.json", {"state": "running"})
            with self.assertRaisesRegex(ValueError, "active campaign"):
                prepare_pilot(campaign, root / "prepared", ["r1-a"], sample_count=1)

    def test_rejects_valid_but_incompatible_sources_and_ambiguous_attempts(self):
        for fault in ("source", "attempt"):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                campaign = saved_campaign(root)
                attempt = campaign / "attempts/r1-b/attempt-0001/result"
                if fault == "source":
                    corpus = json.loads((attempt / "corpus.json").read_text())
                    corpus[0]["text"] = "A different source report."
                    write_json(attempt / "corpus.json", corpus)
                    manifest = json.loads((attempt / "input-manifest.json").read_text())
                    manifest["documents"][0]["text_sha256"] = text_sha256(
                        corpus[0]["text"]
                    )
                    write_json(attempt / "input-manifest.json", manifest)
                    expected = "content differs"
                else:
                    write_json(
                        campaign / "attempts/r1-b/attempt-0002/result/accepted.json",
                        {"success": True},
                    )
                    expected = "exactly one accepted"

                with self.assertRaisesRegex(ValueError, expected):
                    prepare_pilot(
                        campaign, root / "prepared", ["r1-a", "r1-b"],
                        document_ids=["one"],
                    )
                self.assertFalse((root / "prepared").exists())

    def test_embedding_audit_retains_truncation_even_when_embeddings_are_reused(self):
        class Model:
            max_seq_length = 3

            def tokenizer(self, values, **kwargs):
                return {"input_ids": [list(range(len(value))) for value in values]}

            def encode(self, values, **kwargs):
                return [1.0]

        encoder = _AuditedEncoder(Model())
        encoder.audit = {"embedding_calls": []}

        encoder.encode(["long", "ok"])
        encoder.encode(["long", "ok"])

        calls = encoder.audit["embedding_calls"]
        self.assertEqual(calls[0]["truncated_sentence_indices"], [0])
        self.assertEqual(calls[1]["truncated_sentence_indices"], [0])
        self.assertTrue(calls[1]["reused_embeddings"])
