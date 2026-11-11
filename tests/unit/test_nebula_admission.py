"""Protect admission gates and recovery without model downloads or GPU work."""

from pathlib import Path
import json
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from spark_llm_summarization.artifacts import file_sha256, write_new
from spark_llm_summarization.experiments import nebula_admission as admission


class NebulaAdmissionTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.study = Path(temporary.name)
        self.output = self.study / "admission"
        self.output.mkdir()
        self.identity = dict(
            campaign_id="frozen", plan_sha256="plan", requirements_sha256="pairs"
        )
        self.inputs = patch.object(
            admission, "admission_inputs", return_value=({}, self.identity)
        )
        self.inputs.start()
        self.addCleanup(self.inputs.stop)

    def decision(self, *, ready=True, identity=None, files=None):
        write_new(
            self.output / "decision.json",
            dict(
                ready=ready,
                identity=identity or self.identity,
                files=files or {},
            ),
        )

    def test_missing_or_false_decision_never_admits_benchmarks(self):
        with self.assertRaisesRegex(ValueError, "admission checks are required"):
            admission.require_admission(self.study)

        self.decision(ready=False)
        with self.assertRaisesRegex(ValueError, "no checksum-bound evidence"):
            admission.require_admission(self.study)

    def test_another_campaign_cannot_reuse_an_admission(self):
        self.decision(identity=dict(campaign_id="different"))
        with self.assertRaisesRegex(ValueError, "different inputs"):
            admission.require_admission(self.study)

    def test_changed_evidence_invalidates_the_decision(self):
        evidence = self.output / "proof.json"
        evidence.write_text("{}")
        self.decision(files={"proof.json": file_sha256(evidence)})
        self.assertTrue(admission.require_admission(self.study)["ready"])

        evidence.write_text('{"changed":true}')
        with self.assertRaisesRegex(ValueError, "evidence changed"):
            admission.require_admission(self.study)

    def test_decision_without_evidence_or_with_escaping_path_is_rejected(self):
        self.decision(files={"../outside.json": "checksum"})
        with self.assertRaisesRegex(ValueError, "escapes"):
            admission.require_admission(self.study)

    def test_existing_queue_request_is_polled_without_a_duplicate_submission(self):
        directory = self.output / "job"
        queue = directory / "queue"
        queue.mkdir(parents=True)
        command = ["original", "command"]
        write_new(queue / "request.json", dict(command=command))
        write_new(queue / "submission.json", dict(task_id="task"))
        with (
            patch.object(admission, "wait_for_finish", return_value=0) as wait,
            patch.object(admission, "queued_executor") as submit,
        ):
            admission.run_queued_check(command, source=self.study, directory=directory)

        wait.assert_called_once_with(queue, "task")
        submit.assert_not_called()

    def test_failed_queued_check_is_not_implicitly_retried(self):
        directory = self.output / "job"
        queue = directory / "queue"
        queue.mkdir(parents=True)
        write_new(queue / "request.json", dict(command=["original"]))
        write_new(queue / "submission.json", dict(task_id="task"))
        with (
            patch.object(admission, "wait_for_finish", return_value=1),
            patch.object(admission, "queued_executor") as submit,
        ):
            with self.assertRaisesRegex(RuntimeError, "failed"):
                admission.run_queued_check(
                    ["original"], source=self.study, directory=directory
                )

        submit.assert_not_called()

    def test_queued_commands_pass_the_real_launcher_dry_run(self):
        root = Path(__file__).resolve().parents[2]
        config = root / "configs/nebula.toml"
        for script in (
            "cluster_smoke.py",
            "check_batch_capacity.py",
            "run_pipeline.py",
        ):
            with self.subTest(script=script):
                command = admission.queued_check_command(
                    root, config, script, ["--output", str(self.output / "unused")]
                )
                command[0] = sys.executable
                command.insert(2, "--dry-run")
                result = subprocess.run(command, capture_output=True, text=True)

                self.assertEqual(result.returncode, 0, result.stderr)
                actual = json.loads(result.stdout)["command"]
                entrypoint = actual.index(str(root / "scripts" / script))
                forwarded = actual[entrypoint + 1 :]
                self.assertEqual(forwarded.count("--config"), 1)
                self.assertEqual(
                    forwarded[forwarded.index("--config") + 1], str(config)
                )

    def test_preparation_cannot_be_reused_after_input_changes(self):
        config = self.output / "config.json"
        manifest = self.output / "manifest.json"
        config.write_text("{}")
        write_new(
            manifest,
            dict(statistics=dict(document_count=500, total_source_tokens=5000)),
        )
        receipt = dict(
            input_file_sha256=dict(
                config=file_sha256(config), manifest=file_sha256(manifest)
            ),
            document_count=500,
            total_source_tokens=5000,
            source_content_and_reference_hashes_verified=True,
        )
        admission.validate_preparation(receipt, config, manifest)

        config.write_text('{"changed":true}')
        with self.assertRaisesRegex(ValueError, "different frozen inputs"):
            admission.validate_preparation(receipt, config, manifest)
