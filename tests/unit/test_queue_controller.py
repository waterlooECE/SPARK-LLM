"""Check captured queue execution without changing frozen implementation."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from spark_llm_summarization.experiments import queue_controller


ROOT = Path(__file__).resolve().parents[2]


class QueueControllerTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="queue controller ")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.study = self.root / "study"
        self.campaign = self.study / "input-shape"
        self.frozen = self.campaign / "source/src/spark_llm_summarization/experiments"
        self.frozen.mkdir(parents=True)
        self.write(self.frozen.parent / "__init__.py", "")
        self.write(self.frozen / "__init__.py", "")
        runner = """from pathlib import Path
def run_campaign(campaign, *, executor, **kwargs):
    output=Path(campaign)/'frozen-library-used'
    with output.open('w') as log:
        executor(['frozen-command'],cwd=Path(campaign)/'source',env={},log=log)
"""
        self.write(self.frozen / "runner.py", runner)
        self.write(self.frozen / "gpu_queue.py", "# frozen queue adapter\n")
        self.write(
            self.frozen / "analysis.py",
            "def report_campaign(path):\n    return {'complete':True,'run_states':{'success':1}}\n",
        )
        files = {
            str(path.relative_to(self.campaign)): queue_controller.checksum(path)
            for path in self.campaign.rglob("*.py")
        }
        plan = dict(
            campaign_id="frozen-campaign",
            files=files,
            conditions=[dict(id="scalar"), dict(id="batched")],
        )
        self.write_json(self.campaign / "plan.json", plan)
        self.write(
            self.campaign / "plan.sha256",
            queue_controller.checksum(self.campaign / "plan.json"),
        )
        self.write_json(
            self.study / "checks/input-shape-required-pairs.json", dict(comparisons=[])
        )
        self.admission = self.study / "admission"
        self.write_json(
            self.admission / "gpu-identity.json",
            dict(capacity_compatibility_success=True, physical_identity_success=True),
        )
        self.write_json(
            self.admission / "pilot-review.json", dict(rejected_runs=[], runs=[{}, {}])
        )
        self.identity = dict(
            campaign_id=plan["campaign_id"],
            plan_sha256=queue_controller.checksum(self.campaign / "plan.json"),
            requirements_sha256=queue_controller.checksum(
                self.study / "checks/input-shape-required-pairs.json"
            ),
        )
        self.decision = dict(ready=False, identity=self.identity)
        self.seal_evidence()

        self.source = self.root / "new controller source"
        self.write(
            self.source / "scripts/run_queue_campaign.py",
            (ROOT / "scripts/run_queue_campaign.py").read_text(),
        )
        package = self.source / "src/spark_llm_summarization"
        self.write(
            package / "experiments/queue_controller.py",
            Path(queue_controller.__file__).read_text(),
        )
        self.write(package / "execution/queued_job.py", "# fixture supervisor\n")
        self.write(
            package / "experiments/gpu_queue.py",
            """def require_clean_attempts(campaign):
    pass
def queued_executor(command, *, cwd, env, log, supervisor_source):
    assert command==['frozen-command']
    assert supervisor_source.is_file()
    log.write('captured adapter; frozen command')
    return 0
""",
        )

    def write(self, path, text):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    def write_json(self, path, record):
        self.write(path, json.dumps(record))

    def seal_evidence(self):
        self.decision["files"] = {
            path.name: queue_controller.checksum(path)
            for path in self.admission.glob("*.json")
            if path.name != "decision.json"
        }
        self.write_json(self.admission / "decision.json", self.decision)

    def prepare(self):
        return queue_controller.prepare_queue_controller(self.study, self.source)

    def controller_path(self):
        pointer = json.loads((self.study / "control/queue-controller.json").read_text())
        return self.study / "control" / pointer["directory"]

    def test_capture_preserves_original_evidence_and_source_bytes(self):
        original = {
            str(path): path.read_bytes()
            for root in (self.campaign, self.admission)
            for path in root.rglob("*")
            if path.is_file()
        }
        manifest = self.prepare()
        self.assertEqual(
            queue_controller.require_queue_controller(self.study), manifest
        )
        for name, content in original.items():
            self.assertEqual(Path(name).read_bytes(), content)

        self.assertFalse(
            json.loads((self.admission / "decision.json").read_text())["ready"]
        )

    def test_capture_does_not_waive_a_capacity_failure(self):
        self.write_json(
            self.admission / "gpu-identity.json",
            dict(capacity_compatibility_success=False, physical_identity_success=True),
        )
        self.seal_evidence()
        with self.assertRaisesRegex(ValueError, "capacity is unproven"):
            self.prepare()

    def test_missing_pilots_are_rejected(self):
        self.write_json(
            self.admission / "pilot-review.json", dict(rejected_runs=[], runs=[{}])
        )
        self.seal_evidence()
        with self.assertRaisesRegex(ValueError, "coverage"):
            self.prepare()

    def test_modified_controller_or_evidence_is_rejected(self):
        self.prepare()
        adapter = self.controller_path() / "gpu_queue.py"
        adapter.write_text("changed")
        with self.assertRaisesRegex(ValueError, "controller changed"):
            queue_controller.require_queue_controller(self.study)

    def test_original_evidence_tampering_cannot_be_authorized(self):
        self.write_json(
            self.admission / "pilot-review.json",
            dict(rejected_runs=[], runs=[{}, {}, {}]),
        )
        with self.assertRaisesRegex(ValueError, "evidence changed"):
            self.prepare()

    def test_controller_runs_the_frozen_library_with_its_captured_adapter(self):
        self.prepare()
        script = self.controller_path() / "run_queue_campaign.py"
        result = subprocess.run(
            [
                sys.executable,
                str(script),
                "run",
                str(self.campaign),
                "--execution-backend",
                "gpu_submit",
                "--max-runs",
                "1",
            ],
            env=dict(os.environ, PYTHONPATH=str(self.campaign / "source/src")),
            capture_output=True,
            text=True,
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            (self.campaign / "frozen-library-used").read_text(),
            "captured adapter; frozen command",
        )

    def test_controller_rejects_imports_from_an_unfrozen_checkout(self):
        self.prepare()
        script = self.controller_path() / "run_queue_campaign.py"
        other = self.root / "other/src"
        shutil.copytree(self.campaign / "source/src", other)
        result = subprocess.run(
            [
                sys.executable,
                str(script),
                "run",
                str(self.campaign),
                "--execution-backend",
                "gpu_submit",
            ],
            env=dict(os.environ, PYTHONPATH=str(other)),
            capture_output=True,
            text=True,
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("frozen implementation", result.stderr)

    def test_remote_attempt_selects_the_controller_with_frozen_imports(self):
        from spark_llm_summarization.experiments import runner, study_remote

        self.prepare()
        pointer_path = self.study / "control/queue-controller.json"
        run = dict(run_id="r001", order_index=0)
        plan = dict(campaign_id="frozen-campaign", order=[run])
        options = dict(
            run_id="r001",
            campaign="input-shape",
            execution_backend="gpu_submit",
            queue_controller_sha256=queue_controller.checksum(pointer_path),
        )
        with (
            patch.object(runner, "attempts_for", return_value=[]),
            patch.object(
                study_remote.subprocess,
                "run",
                side_effect=RuntimeError("stop before execution"),
            ) as execute,
        ):
            with self.assertRaisesRegex(RuntimeError, "stop before execution"):
                study_remote.run_attempt(self.study, self.campaign, plan, options)

        command = execute.call_args.args[0]
        self.assertIn(
            str((self.controller_path() / "run_queue_campaign.py").resolve()), command
        )
        self.assertEqual(
            execute.call_args.kwargs["env"]["PYTHONPATH"],
            str(self.campaign / "source/src"),
        )


if __name__ == "__main__":
    unittest.main()
