"""Check that the streaming handoff waits for verified 14B cleanup."""

from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from spark_llm_summarization.artifacts import file_sha256, write_new
from spark_llm_summarization.experiments import nebula_streaming_handoff as handoff


class StreamingHandoffTests(unittest.TestCase):
    def test_predecessor_keeps_the_gate_closed_until_accepted_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            campaign = root / "runs/14b/input-shape"
            campaign.mkdir(parents=True)
            plan_path = campaign / "plan.json"
            write_new(plan_path, dict(campaign_id="previous"))
            predecessor = dict(
                id="14b", plan_sha256=file_sha256(plan_path), final_run_id="r003-b8"
            )
            attempt = campaign / "attempts/r003-b8/attempt-0001"
            (attempt / "queue").mkdir(parents=True)
            (attempt / "result").mkdir()
            write_new(attempt / "queue/request.json", dict(token="same"))
            write_new(attempt / "result/accepted.json", dict(success=True))
            write_new(
                attempt / "queue/finish.json",
                dict(token="different", exit_code=0, cleanup_complete=True),
            )

            phases = []
            with (
                patch.object(
                    handoff,
                    "session_status",
                    side_effect=[
                        dict(active=True, phase="running"),
                        dict(active=False),
                    ],
                ),
                patch.object(handoff, "verify_completed_study") as verify,
                patch.object(handoff.time, "sleep"),
            ):
                with self.assertRaisesRegex(ValueError, "no accepted cleanup receipt"):
                    handoff._wait_for_predecessor(
                        root,
                        predecessor,
                        root,
                        lambda phase, **_: phases.append(phase),
                        60,
                    )

            self.assertEqual(phases, ["waiting_for_14b"])
            verify.assert_called_once()
