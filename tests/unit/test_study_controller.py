"""Sequential stages, verified checkpoints and interruption recovery on CPU."""

import io
import shutil
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from spark_llm_summarization.artifacts import file_sha256, read_json
from spark_llm_summarization.experiments.analysis import (
    report_campaign,
    summarize_campaign,
)
from spark_llm_summarization.experiments.bundles import create_bundle
from spark_llm_summarization.experiments.runner import load_campaign
from spark_llm_summarization.experiments.study import (
    StudySSH,
    frozen_report,
    run_study,
    stage_sequence,
)
from spark_llm_summarization.experiments.study_remote import run_attempt
from tests.fixtures.campaigns import CampaignFixture


class LocalTransport:
    """Exercise the checkpoint protocol with real archives and a fake executor."""

    def __init__(self, root, executor):
        self.root = root
        self.executor = executor
        self.submissions = []
        self.corrupt_copy = False
        self.fail = False

    def require_idle(self, config):
        self.submissions.append(
            (config["execution"]["gpu_workers"], config["batching"]["chunk_width"])
        )
        return [dict(host="test-worker", gpu_applications="")]

    def copy(self, source, destination):
        shutil.copyfile(source, destination)
        if self.corrupt_copy and source.endswith("-reports.tar.gz"):
            with Path(destination).open("ab") as stream:
                stream.write(b"corrupted copy")

    def request(self, operation, campaign, **fields):
        directory = self.root / campaign
        plan = load_campaign(directory)
        if operation == "report":
            return dict(plan=plan, report=summarize_campaign(directory))

        if operation == "bundle":
            stage = fields["stage"] or "evaluation"
            archive = self.root / "bundles" / f"{campaign}-{stage}-complete.tar.gz"
            create_bundle(directory, archive)
            return dict(path=str(archive), sha256=file_sha256(archive))

        def execute(arguments, **kwargs):
            stage = fields.get("stage")
            run = next(
                run for run in plan["order"] if run["run_id"] == fields["run_id"]
            )
            stage = run.get("stage", stage)
            executor = (lambda *args, **kwargs: 7) if self.fail else self.executor
            from spark_llm_summarization.experiments.runner import run_campaign

            with redirect_stdout(io.StringIO()):
                run_campaign(
                    directory,
                    max_runs=1,
                    through_stage=stage,
                    executor=executor,
                    retry_incomplete="--retry-incomplete" in arguments,
                )
            report_campaign(directory)
            return SimpleNamespace(returncode=1 if self.fail else 0)

        with patch(
            "spark_llm_summarization.experiments.study_remote.subprocess.run",
            side_effect=execute,
        ):
            return run_attempt(
                self.root, directory, plan, dict(campaign=campaign, **fields)
            )


class StudyControllerTests(CampaignFixture, unittest.TestCase):
    def setUp(self):
        super().setUp()
        principal_conditions = [
            dict(
                id=f"stage-{workers}",
                manifest=str(self.evaluation),
                gpu_workers=workers,
                partition_policy="equal_count",
                stage=f"stage-{workers}",
            )
            for workers in (1, 2)
        ]
        self.freeze(
            purpose="benchmark",
            name="principal",
            conditions=principal_conditions,
            stage_order=["stage-1", "stage-2"],
        )
        self.freeze(
            purpose="benchmark",
            name="natural",
            conditions=[
                dict(
                    id="natural",
                    manifest=str(self.evaluation),
                    gpu_workers=1,
                    partition_policy="equal_count",
                )
            ],
        )
        self.local, self.remote = self.root / "local study", self.root / "remote study"
        for root in (self.local, self.remote):
            root.mkdir()
            for name in ("principal", "natural"):
                shutil.copytree(self.root / name, root / name)

        self.transport = LocalTransport(self.remote, self.successful_executor)

    def execute_batch(self, *, campaigns=("principal", "natural"), retry_runs=()):
        def report(study, campaign):
            directory = Path(study) / campaign
            return dict(
                plan=load_campaign(directory), report=summarize_campaign(directory)
            )

        with patch(
            "spark_llm_summarization.experiments.study.frozen_report",
            side_effect=report,
        ):
            with redirect_stdout(io.StringIO()):
                run_study(
                    self.local,
                    self.transport,
                    campaigns=campaigns,
                    retry_runs=retry_runs,
                )

    def test_named_supporting_campaign_does_not_require_unrelated_campaigns(self):
        for root in (self.local, self.remote):
            (root / "principal").rename(root / "execution-policy")
            shutil.rmtree(root / "natural")

        self.execute_batch(campaigns=["execution-policy"])

        self.assertTrue(summarize_campaign(self.local / "execution-policy")["complete"])
        self.assertEqual(len(self.transport.submissions), 6)
        self.assertEqual(
            read_json(self.local / "status.json")["state"], "study_complete"
        )

    def test_invalid_or_duplicate_campaign_selection_is_rejected(self):
        for campaigns in (
            [],
            ["principal", "principal"],
            ["../principal"],
            ["/principal"],
        ):
            with self.subTest(campaigns=campaigns), self.assertRaises(ValueError):
                stage_sequence(self.local, campaigns)

    def test_stages_follow_frozen_order_save_every_run_and_skip_verified_work(self):
        expected = [
            run["run_id"]
            for selected in stage_sequence(self.local)
            for run in selected["runs"]
        ]

        self.execute_batch()

        requests = []
        for campaign in ("principal", "natural"):
            plan = load_campaign(self.local / campaign)
            for run in plan["order"]:
                attempt = (
                    self.local / campaign / "attempts" / run["run_id"] / "attempt-0001"
                )
                requests.append(read_json(attempt / "request.json")["run"]["run_id"])
                receipt = (
                    self.local
                    / "control"
                    / f"{campaign}-{run['order_index'] + 1:03d}-{run['run_id']}-verified.json"
                )
                self.assertTrue(read_json(receipt)["summary_byte_identical"])
            self.assertTrue(summarize_campaign(self.local / campaign)["complete"])

        self.assertEqual(requests, expected)
        self.assertEqual(
            read_json(self.local / "status.json")["state"], "study_complete"
        )
        submissions = len(self.transport.submissions)
        pool_checks = sorted((self.local / "control").glob("*-pool-check-*.json"))
        self.assertEqual(len(pool_checks), submissions)
        pool_bytes = {path: path.read_bytes() for path in pool_checks}
        for path in pool_checks:
            check = read_json(path)
            self.assertTrue(check["run_id"])
            self.assertTrue(check["campaign_id"])
            self.assertTrue(check["checked_utc"])
            self.assertEqual(
                check["hosts"], [dict(host="test-worker", gpu_applications="")]
            )

        self.execute_batch()
        self.assertEqual(len(self.transport.submissions), submissions)
        self.assertEqual(pool_bytes, {path: path.read_bytes() for path in pool_checks})
        self.assertEqual(
            len(list((self.local / "control").glob("*-pool-check-*.json"))), submissions
        )
        self.assertEqual(
            len(list((self.local / "bundles").glob("*-complete.tar.gz"))), 3
        )

    def test_failed_run_is_collected_before_batch_stops(self):
        self.transport.fail = True

        with self.assertRaisesRegex(RuntimeError, "evidence saved locally"):
            self.execute_batch()

        self.assertEqual(len(self.transport.submissions), 1)
        self.assertEqual(len(list((self.local / "control").glob("*-verified.json"))), 1)
        self.assertFalse((self.remote / "natural/attempts").exists())
        self.assertEqual(
            read_json(self.local / "status.json")["state"], "stopped_error"
        )
        with self.assertRaisesRegex(RuntimeError, "Review retained"):
            self.execute_batch()

        self.assertEqual(len(self.transport.submissions), 1)

    def test_interrupted_copy_resumes_collection_without_repeating_gpu_work(self):
        self.transport.corrupt_copy = True

        with self.assertRaisesRegex(ValueError, "checksum differs"):
            self.execute_batch()

        self.assertEqual(len(self.transport.submissions), 1)
        self.assertFalse(list((self.local / "control").glob("*-verified.json")))
        self.transport.corrupt_copy = False
        self.execute_batch()

        self.assertEqual(len(self.transport.submissions), 9)
        self.assertEqual(
            read_json(self.local / "status.json")["accepted_and_locally_verified"], 3
        )
        self.assertEqual(
            len(list((self.remote / "principal/attempts").glob("*/attempt-*"))), 6
        )

    def test_existing_controller_lock_rejects_a_second_batch(self):
        (self.local / "control").mkdir()
        with (self.local / "control/controller.lock").open("a") as lock:
            import fcntl

            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with self.assertRaisesRegex(RuntimeError, "Another study controller"):
                self.execute_batch()

        self.assertFalse(self.transport.submissions)

    def test_local_report_revalidates_using_the_retained_package(self):
        result = frozen_report(self.local, "principal")

        self.assertEqual(result["plan"], load_campaign(self.local / "principal"))
        self.assertEqual(result["report"]["run_states"], dict(pending=6))

    def test_mismatched_remote_plan_stops_before_submitting_work(self):
        from copy import deepcopy

        original_request = self.transport.request

        def changed_plan(operation, campaign, **fields):
            result = original_request(operation, campaign, **fields)
            if operation == "report":
                result = deepcopy(result)
                result["plan"]["campaign_id"] = "changed"
            return result

        with patch.object(self.transport, "request", side_effect=changed_plan):
            with self.assertRaisesRegex(ValueError, "frozen plans differ"):
                self.execute_batch()

        self.assertFalse(self.transport.submissions)
        self.assertFalse((self.remote / "principal/attempts").exists())

    def test_unfinished_remote_attempt_is_not_restarted(self):
        first = load_campaign(self.remote / "principal")["order"][0]
        attempt = self.remote / "principal/attempts" / first["run_id"] / "attempt-0001"
        attempt.mkdir(parents=True)

        with self.assertRaisesRegex(RuntimeError, "remains unfinished"):
            self.execute_batch()

        self.assertFalse(self.transport.submissions)
        self.assertEqual(list(attempt.parent.iterdir()), [attempt])

    def test_explicit_retry_keeps_uncollected_history_and_is_not_repeated(self):
        first = load_campaign(self.remote / "principal")["order"][0]
        attempt = self.remote / "principal/attempts" / first["run_id"] / "attempt-0001"
        attempt.mkdir(parents=True)
        (attempt / "driver.log").write_text("quota interrupted this attempt\n")

        self.execute_batch(retry_runs=[first["run_id"]])

        local_run = self.local / "principal/attempts" / first["run_id"]
        self.assertEqual(
            (local_run / "attempt-0001/driver.log").read_text(),
            "quota interrupted this attempt\n",
        )
        retry = read_json(local_run / "attempt-0002/request.json")
        self.assertTrue(retry["retried_outside_original_order"])
        self.assertEqual(retry["attempt_number"], 2)
        report = summarize_campaign(self.local / "principal")
        self.assertTrue(report["complete"])
        self.assertEqual(report["attempt_states"], dict(success=6, unfinished=1))
        submissions = len(self.transport.submissions)

        self.execute_batch()

        self.assertEqual(len(self.transport.submissions), submissions)
        self.assertEqual(len(list(local_run.iterdir())), 2)

    def test_explicit_retry_preserves_previously_collected_failure_receipts(self):
        first = load_campaign(self.remote / "principal")["order"][0]
        self.transport.fail = True
        with self.assertRaisesRegex(RuntimeError, "evidence saved locally"):
            self.execute_batch()

        previous = {
            path: path.read_bytes()
            for path in (self.local / "control").glob("*-*.json")
        }
        self.transport.fail = False

        self.execute_batch(retry_runs=[first["run_id"]])

        for path, contents in previous.items():
            self.assertEqual(path.read_bytes(), contents)

        receipt = (
            self.local
            / "control"
            / (f"principal-001-{first['run_id']}-attempt-0002-verified.json")
        )
        self.assertTrue(read_json(receipt)["success"])
        self.assertEqual(read_json(receipt)["attempt_number"], 2)

    def test_unknown_retry_run_is_rejected_before_submission(self):
        with self.assertRaisesRegex(ValueError, "exactly one"):
            self.execute_batch(retry_runs=["r999-unknown"])

        self.assertFalse(self.transport.submissions)

    def test_uncollected_failed_attempt_is_collected_without_an_implicit_retry(self):
        self.transport.fail = True
        self.transport.corrupt_copy = True
        with self.assertRaisesRegex(ValueError, "checksum differs"):
            self.execute_batch()

        self.transport.corrupt_copy = False
        with self.assertRaisesRegex(RuntimeError, "evidence saved locally"):
            self.execute_batch()

        first = load_campaign(self.remote / "principal")["order"][0]
        attempts = self.remote / "principal/attempts" / first["run_id"]
        self.assertEqual([path.name for path in attempts.iterdir()], ["attempt-0001"])
        self.assertEqual(
            summarize_campaign(self.local / "principal")["attempt_states"],
            dict(failed=1),
        )

    def test_ssh_payload_keeps_paths_with_spaces_as_single_arguments(self):
        import json
        import shlex
        import subprocess
        import sys

        connection = StudySSH(
            "user@host", "/remote study's path\nnext line", "/driver python"
        )
        connection.source = (
            "import json, sys\nprint(json.dumps(json.loads(sys.argv[1])))\n"
        )
        with patch(
            "spark_llm_summarization.experiments.study.subprocess.run"
        ) as execute:
            execute.return_value = SimpleNamespace(returncode=0, stdout='{"ok":true}')
            result = connection.request("report", "principal")

        arguments = shlex.split(execute.call_args.args[0][-1])
        self.assertEqual(arguments, ["/driver python", "-"])
        self.assertNotIn("\n", execute.call_args.args[0][-1])
        transported = subprocess.run(
            [sys.executable, "-"],
            input=execute.call_args.kwargs["input"],
            text=True,
            capture_output=True,
            check=True,
        )
        self.assertEqual(json.loads(transported.stdout)["study"], connection.study)
        self.assertTrue(result["ok"])
