"""Check conservative ending flags and final-call selection from saved evidence."""

import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from spark_llm_summarization.measurement.summary_endings import (
    ending_flags,
    screen_campaign_endings,
)


def write_json(path: Path, value) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value))


def stopping(*, capped=False) -> dict:
    return dict(
        generated_tokens=16 if capped else 8,
        eos_reached=not capped,
        hit_token_cap=capped,
    )


class SummaryEndingTests(unittest.TestCase):
    def test_cap_hit_can_end_a_complete_sentence_with_markdown_and_quotes(self):
        flags = ending_flags('**"The report agrees." **\n', stopping(capped=True), 16)

        self.assertTrue(flags["hit_token_cap"])
        self.assertTrue(flags["terminal_punctuation"])
        self.assertFalse(flags["cap_without_terminal_punctuation"])
        self.assertFalse(flags["connector_ending_flag"])

    def test_lexical_flags_do_not_assign_a_factuality_or_completeness_score(self):
        fragment = ending_flags("The report found that the", stopping(capped=True), 16)
        bullet = ending_flags("- Additional supporting evidence", stopping(), 16)

        self.assertTrue(fragment["connector_ending_flag"])
        self.assertTrue(fragment["cap_without_terminal_punctuation"])
        self.assertFalse(bullet["terminal_punctuation"])
        self.assertFalse(bullet["hit_token_cap"])
        self.assertNotIn("unfinished", fragment)
        self.assertNotIn("factual_error", fragment)

    def test_inconsistent_stopping_evidence_is_rejected(self):
        statistics = stopping()
        statistics["hit_token_cap"] = True

        with self.assertRaisesRegex(ValueError, "stopping flags"):
            ending_flags("A summary.", statistics, 16)

    def test_final_merge_is_counted_once_instead_of_capped_intermediate_calls(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            campaign = root / "campaign"
            ordered = [
                dict(condition_id="only", repetition=rep, run_id=f"r{rep}")
                for rep in (1, 2)
            ]
            write_json(
                campaign / "plan.json",
                dict(
                    campaign_id="fixture",
                    repetitions=2,
                    conditions=[dict(id="only")],
                    order=ordered,
                ),
            )
            document = dict(
                document_id="report",
                text="Source text.",
                reference_summary="Reference text.",
            )
            summary = "The conclusion is supported."
            digest = lambda text: hashlib.sha256(text.encode()).hexdigest()
            for run in ordered:
                result = campaign / "attempts" / run["run_id"] / "attempt-0001/result"
                write_json(result / "corpus.json", [document])
                write_json(
                    result / "summaries.json",
                    [dict(document_id="report", summary=summary)],
                )
                write_json(
                    result / "accepted.json",
                    dict(success=True, summaries={"report": digest(summary)}),
                )
                write_json(
                    result / "input-manifest.json",
                    dict(
                        documents=[
                            dict(
                                document_id="report",
                                text_sha256=digest(document["text"]),
                                reference_sha256=digest(document["reference_summary"]),
                            )
                        ]
                    ),
                )
                write_json(
                    result / "plans.json", {"report": dict(final_node_id="merge:0:0")}
                )
                write_json(
                    result / "resolved-config.json",
                    dict(
                        generation=dict(max_new_tokens=16),
                        chunking=dict(max_source_tokens=2048),
                        batching=dict(chunk_width=1),
                    ),
                )
                write_json(result / "raw/session.json", dict(run_id=run["run_id"]))
                events = [
                    dict(
                        run_id=run["run_id"],
                        event="call_completed",
                        call_id=f"report/{node}",
                        statistics=stopping(capped=capped),
                    )
                    for node, capped in (("chunk:0", True), ("merge:0:0", False))
                ]
                traces = result / "raw/traces/events.jsonl"
                traces.parent.mkdir(parents=True)
                traces.write_text("\n".join(json.dumps(event) for event in events))

            report = screen_campaign_endings(campaign, root / "screen")

            self.assertEqual(report["screened_condition_document_pairs"], 1)
            self.assertEqual(report["conditions"][0]["matched_repetitions"], 2)
            self.assertEqual(report["conditions"][0]["counts"]["hit_token_cap"], 0)
            self.assertEqual(report["conditions"][0]["counts"]["eos_reached"], 1)
