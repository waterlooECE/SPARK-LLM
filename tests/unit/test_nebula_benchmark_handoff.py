"""Protect automatic handoff gates and byte-preserving admission evidence reuse."""

from contextlib import ExitStack
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from spark_llm_summarization.experiments import nebula_admission_reuse as reuse
from spark_llm_summarization.experiments import nebula_benchmark_handoff as handoff


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value) + "\n")


class AdmissionReuseTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.original = self.root / "original/result"
        self.destination = self.root / "admission/pilot"
        self.campaign = self.root / "campaign"
        self.config = self.campaign / "config.json"
        self.controls = dict(
            model=dict(name="fixed-model"), generation=dict(max_new_tokens=1024)
        )
        write(self.config, self.controls)
        write(
            self.campaign / "calibration.json",
            dict(documents=[dict(document_id="fixed")]),
        )
        write(self.original / "resolved-config.json", self.controls)
        write(self.original / "accepted.json", dict(success=True, mode="calibration"))
        write(self.original / "analysis-complete.json", dict(success=True))
        write(
            self.original / "input-manifest.json",
            dict(documents=[dict(document_id="fixed")]),
        )
        write(
            self.original.parent / "queue/finish.json",
            dict(exit_code=0, cleanup_complete=True),
        )
        write(self.original.parent / "status.json", dict(success=True))
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.stack.enter_context(
            patch.object(
                reuse,
                "load_campaign",
                return_value=dict(
                    files={"source/src/fixed.py": "saved"},
                    calibration=dict(path="calibration.json"),
                ),
            )
        )
        self.stack.enter_context(
            patch.object(
                reuse, "saved_software", return_value={"src/fixed.py": "saved"}
            )
        )

    def copy(self):
        return reuse.reuse_admission_result(
            self.original,
            self.destination,
            campaign=self.campaign,
            config=self.config,
            capacity=False,
        )

    def test_reuses_exact_bytes_without_changing_originals_and_rechecks_copies(self):
        before = {p.name: p.read_bytes() for p in self.original.iterdir()}
        result = self.copy()

        self.assertEqual(before, {p.name: p.read_bytes() for p in result.iterdir()})
        self.assertEqual(
            before, {p.name: p.read_bytes() for p in self.original.iterdir()}
        )
        self.assertEqual(self.copy(), result)
        (result / "accepted.json").write_text("{}")
        with self.assertRaisesRegex(ValueError, "bytes changed"):
            self.copy()

    def test_unfinished_or_failed_queue_work_cannot_be_reused(self):
        path = self.original.parent / "queue/finish.json"
        path.unlink()
        with self.assertRaisesRegex(ValueError, "terminal queue"):
            self.copy()

        write(path, dict(exit_code=1, cleanup_complete=True))
        with self.assertRaisesRegex(ValueError, "successfully and cleanly"):
            self.copy()
        self.assertFalse(self.destination.exists())

    def test_model_controls_and_source_identity_must_match(self):
        with patch.object(
            reuse, "saved_software", return_value={"src/fixed.py": "changed"}
        ):
            with self.assertRaisesRegex(ValueError, "different retained software"):
                self.copy()

        write(self.original / "resolved-config.json", dict(model=dict(name="another")))
        with self.assertRaisesRegex(ValueError, "different configuration"):
            self.copy()

    def test_calibration_selection_and_analysis_must_be_complete(self):
        write(self.original / "analysis-complete.json", dict(success=False))
        with self.assertRaisesRegex(ValueError, "completely accepted"):
            self.copy()

        write(self.original / "analysis-complete.json", dict(success=True))
        write(self.original / "input-manifest.json", dict(documents=[]))
        with self.assertRaisesRegex(ValueError, "another calibration selection"):
            self.copy()

    def test_partial_copy_never_becomes_a_silent_retry(self):
        self.destination.mkdir(parents=True)
        with self.assertRaisesRegex(ValueError, "incomplete reuse copy"):
            self.copy()


class BenchmarkHandoffTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.pilot = self.root / "pilot"
        write(self.pilot / "plan.json", {})
        self.plan = dict(
            poll_seconds=0,
            remote_root=str(self.root / "runs"),
            checkpoint_root=str(self.root / "checkpoints"),
            study=dict(id="selected", campaign_id="fixed"),
            driver_python="python",
            controller_root=str(self.root / "controller"),
        )
        write(self.root / "plan.json", self.plan)
        self.binding = dict(
            pilot=self.pilot, study=self.root / "study", screen=self.pilot / "screen"
        )
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.stack.enter_context(
            patch.object(handoff, "validate_handoff", return_value=self.binding)
        )
        self.stack.enter_context(patch.object(handoff, "verify_workflow_binding"))

    def run_patched(self, *, states, admission_error=None):
        events = []
        with (
            patch.object(handoff, "pilot_state", side_effect=states),
            patch.object(
                handoff.time, "sleep", side_effect=lambda _: events.append("wait")
            ),
            patch.object(handoff, "predecessors_complete", return_value=True),
            patch.object(
                handoff,
                "verify_pilots",
                return_value=dict(reuse={}, accepted_evidence_sha256={}),
            ) as verify,
            patch.object(handoff, "_wait_resources"),
            patch.object(
                handoff, "run_admission", side_effect=admission_error
            ) as admission,
            patch.object(handoff, "require_admission"),
            patch.object(handoff, "prepare_queue_controller"),
            patch.object(handoff, "_run_benchmark") as benchmark,
        ):
            if admission_error:
                with self.assertRaises(RuntimeError):
                    handoff.run_handoff(self.root / "plan.json")
            else:
                result = handoff.run_handoff(self.root / "plan.json")
                self.assertEqual(result["state"], "complete")
            return events, verify, admission, benchmark

    def test_waits_for_pilots_then_admits_before_launching_once(self):
        events, verify, admission, benchmark = self.run_patched(
            states=["waiting_for_pilots", "complete"]
        )
        self.assertEqual(events, ["wait"])
        verify.assert_called_once()
        admission.assert_called_once_with(self.binding["study"], reuse={})
        benchmark.assert_called_once()

    def test_failed_validation_stops_without_benchmark_or_retry_loop(self):
        _, _, admission, benchmark = self.run_patched(
            states=["complete"], admission_error=RuntimeError("admission failed")
        )
        benchmark.assert_not_called()
        self.assertEqual(
            json.loads((self.root / "status.json").read_text())["state"], "failed"
        )
        with patch.object(handoff, "pilot_state", return_value="complete"):
            with self.assertRaisesRegex(ValueError, "no automatic retry"):
                handoff.run_handoff(self.root / "plan.json")
        self.assertEqual(admission.call_count, 1)

    def test_check_only_does_not_create_controller_or_execution_state(self):
        with patch.object(handoff, "pilot_state", return_value="waiting_for_pilots"):
            result = handoff.run_handoff(self.root / "plan.json", check_only=True)
        self.assertEqual(result["pilot_state"], "waiting_for_pilots")
        self.assertFalse((self.root / "status.json").exists())
        self.assertFalse((self.root / "operation.lock").exists())

    def test_paused_failed_or_inactive_pilots_never_authorize_handoff(self):
        for state in ["paused", "failed", "running"]:
            write(self.pilot / "status.json", dict(state=state))
            with self.subTest(state=state), self.assertRaises(RuntimeError):
                handoff.pilot_state(self.binding)

    def test_complete_pilot_status_still_waits_for_lock_release(self):
        write(self.pilot / "status.json", dict(state="complete"))
        with patch.object(handoff, "_held", return_value=True):
            self.assertEqual(
                handoff.pilot_state(self.binding), "waiting_for_pilot_shutdown"
            )
        self.assertEqual(handoff.pilot_state(self.binding), "complete")

    def test_existing_benchmark_is_monitored_without_another_launch(self):
        with (
            patch.object(handoff, "session_status", return_value=dict(state="running")),
            patch.object(handoff, "session_active", side_effect=[True, False]),
            patch.object(handoff.time, "sleep"),
            patch.object(handoff.subprocess, "run") as launch,
            patch.object(handoff, "verify_completed_study") as verify,
        ):
            handoff._run_benchmark(self.plan, self.root, lambda *_args, **_kwargs: None)
        launch.assert_not_called()
        verify.assert_called_once()

    def test_unresolved_launch_intent_prevents_duplicate_work(self):
        write(self.root / "benchmark-launch-intent.json", {})
        with patch.object(handoff, "session_status", return_value=None):
            with self.assertRaisesRegex(ValueError, "launch needs reconciliation"):
                handoff._run_benchmark(
                    self.plan, self.root, lambda *_args, **_kwargs: None
                )

    def test_exit_three_is_not_success_without_completion_evidence(self):
        with (
            patch.object(handoff, "session_status", return_value=None),
            patch.object(
                handoff.subprocess, "run", return_value=SimpleNamespace(returncode=3)
            ),
            patch.object(
                handoff,
                "verify_completed_study",
                side_effect=ValueError("missing accepted results"),
            ),
        ):
            with self.assertRaisesRegex(ValueError, "missing accepted results"):
                handoff._run_benchmark(
                    self.plan, self.root, lambda *_args, **_kwargs: None
                )


if __name__ == "__main__":
    unittest.main()
