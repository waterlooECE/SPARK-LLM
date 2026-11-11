"""Check workflow selection and controller handoffs without remote execution."""

from contextlib import redirect_stderr, redirect_stdout
from dataclasses import replace
import io
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from spark_llm_summarization.experiments import cli
from spark_llm_summarization.experiments.catalog import load_catalog


ROOT = Path(__file__).resolve().parents[2]


class StudyCLITests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="study CLI ")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        (self.root / "configs").mkdir()
        (self.root / "configs/studies.toml").write_text(
            "format_version = 1\n"
            "[studies.fixture]\n"
            'description = "Fixture experiment"\n'
            'directory = "fixture-study"\n'
            'campaigns = ["paired"]\n'
            "[studies.fixture.requirements]\n"
            'paired = "checks/required-pairs.json"\n'
        )
        self.settings = self.root / "personal settings.env"
        self.settings.write_text(
            'SERVER="fixture@host"\n'
            'REMOTE_CODE="/shared/tools"\n'
            'REMOTE_PYTHON="/shared/python"\n'
            'REMOTE_STUDIES_ROOT="/shared/studies"\n'
            'LOCAL_STUDIES_ROOT="results/experiments"\n'
        )
        self.study = self.root / "results/experiments/fixture-study"
        (self.study / "checks").mkdir(parents=True)
        (self.study / "checks/required-pairs.json").write_text("{}\n")
        self.output = io.StringIO()
        self.errors = io.StringIO()

    def invoke(self, *arguments):
        with redirect_stdout(self.output), redirect_stderr(self.errors):
            return cli.main(
                [
                    "--root",
                    str(self.root),
                    "--env-file",
                    str(self.settings),
                    *arguments,
                ]
            )

    def analysis_copies(self, *, working=(), snapshot=()):
        evidence = self.study / "evidence"
        (evidence / "checks").mkdir(parents=True)
        (evidence / "checks/required-pairs.json").write_text("{}\n")

        for directory, attempts in ((self.study, working), (evidence, snapshot)):
            campaign = directory / "paired"
            campaign.mkdir()
            (campaign / "plan.json").write_text("{}\n")
            for run, contents in attempts:
                attempt = campaign / "attempts" / run / "attempt-0001"
                attempt.mkdir(parents=True)
                (attempt / "status.json").write_text(contents)

        return evidence

    def test_listing_and_noninteractive_help_do_not_read_personal_settings(self):
        self.settings.unlink()
        with patch.object(cli.sys.stdin, "isatty", return_value=False):
            self.assertEqual(self.invoke(), 0)
            self.assertEqual(self.invoke("studies"), 0)

        self.assertIn("Fixture experiment", self.output.getvalue())
        self.assertIn("resume", self.output.getvalue())

    def test_publication_menu_uses_selected_action_without_personal_settings(self):
        self.settings.unlink()
        with (
            patch.object(cli.sys.stdin, "isatty", return_value=True),
            patch("builtins.input", side_effect=["1", "3"]),
            patch.object(cli.workflows, "publication", return_value=0) as publication,
        ):
            result = self.invoke()

        self.assertEqual(result, 0)
        publication.assert_called_once_with(self.root, "check", None)
        self.assertIn("publication check", self.output.getvalue())

    def test_menu_cancel_does_not_start_a_workflow(self):
        with (
            patch.object(cli.sys.stdin, "isatty", return_value=True),
            patch("builtins.input", side_effect=["4", "0"]),
            patch.object(cli, "execute") as execute,
        ):
            result = self.invoke()

        self.assertEqual(result, 0)
        execute.assert_not_called()

    def test_local_status_does_not_launch_remote_or_analysis_commands(self):
        (self.study / "status.json").write_text('{"state":"study_complete"}')
        with patch.object(cli, "run_local") as run:
            result = self.invoke("status", "fixture", "--watch")

        self.assertEqual(result, 0)
        self.assertIn("study_complete", self.output.getvalue())
        run.assert_not_called()

    def test_status_reads_current_upload_errors_without_rewriting_controller_status(
        self,
    ):
        saved = '{"state":"study_complete","upload_queue":{"pending_operations":0}}'
        (self.study / "status.json").write_text(saved)
        queue = self.study / "control/upload-queue"
        queue.mkdir(parents=True)
        (queue / "status.json").write_text(
            json.dumps(
                dict(
                    pending_operations=2,
                    failed_requests=dict(checkpoint="DNS unavailable"),
                )
            )
        )

        self.assertEqual(self.invoke("status", "fixture"), 0)

        status = json.loads(self.output.getvalue())
        self.assertEqual(status["upload_queue"]["pending_operations"], 2)
        self.assertEqual(
            status["upload_queue"]["failed_requests"]["checkpoint"], "DNS unavailable"
        )
        self.assertEqual((self.study / "status.json").read_text(), saved)

    def test_status_watch_stops_after_controller_publishes_stopped_state(self):
        with (
            patch.object(
                cli,
                "saved_status",
                side_effect=[
                    {"state": "running"},
                    {"state": "time_budget_reached"},
                ],
            ),
            patch.object(cli.time, "sleep") as sleep,
            patch.object(cli, "project_command") as remote,
        ):
            result = self.invoke("status", "fixture", "--watch")

        self.assertEqual(result, 0)
        sleep.assert_called_once_with(5)
        remote.assert_not_called()

    def test_remote_status_requires_explicit_flag(self):
        with patch.object(cli, "project_command") as remote:
            result = self.invoke("status", "fixture", "--remote")

        self.assertEqual(result, 0)
        self.assertEqual(remote.call_args.args[1], "status")

    def test_plan_uses_preview_and_preserves_paths_with_spaces(self):
        with patch.object(
            cli,
            "run_local",
            return_value=subprocess.CompletedProcess(
                [],
                0,
                stdout='[{"campaign":"paired","pending_selected":2}]',
            ),
        ) as run:
            result = self.invoke("plan", "fixture")

        self.assertEqual(result, 0)
        arguments = run.call_args.args[1]
        self.assertIn("--preview", arguments)
        self.assertEqual(
            arguments[arguments.index("--local-study") + 1], str(self.study)
        )
        self.assertIn('"pending_selected": 2', self.output.getvalue())

    def test_foreground_follows_the_same_detached_workflow_and_quality_outcome(self):
        actions = []

        def project(root, action, profile, env_file):
            actions.append(action)
            campaign = self.study / "paired"
            campaign.mkdir(exist_ok=True)
            (campaign / "plan.json").write_text("{}\n")

        def launch(*arguments, **options):
            actions.append("launch")
            self.assertEqual(options["retry_runs"], ["reviewed-run"])
            self.assertEqual(options["max_hours"], 16)
            self.assertTrue(options["analyze"])
            return 0

        with (
            patch.object(cli, "project_command", side_effect=project),
            patch.object(
                cli, "show_plan", side_effect=lambda *a: actions.append("plan")
            ),
            patch.object(cli, "launch_session", side_effect=launch),
            patch.object(
                cli, "show_status", side_effect=lambda *a: actions.append("follow")
            ),
            patch.object(cli, "session_status", return_value={"exit_code": 3}),
        ):
            result = self.invoke(
                "resume",
                "fixture",
                "--foreground",
                "--max-hours",
                "16",
                "--analyze",
                "--retry-run",
                "reviewed-run",
            )

        self.assertEqual(result, 3)
        self.assertEqual(actions, ["collect", "plan", "launch", "follow"])

    def test_running_controller_blocks_resume_before_remote_operations(self):
        (self.study / "status.json").write_text('{"state":"running"}')
        with patch.object(cli, "project_command") as remote:
            result = self.invoke("resume", "fixture")

        self.assertEqual(result, 1)
        self.assertIn("already marked running", self.errors.getvalue())
        remote.assert_not_called()

    def test_stale_running_status_is_identified_without_editing_it(self):
        path = self.study / "status.json"
        original = '{"state":"running"}'
        path.write_text(original)
        control = self.study / "control"
        control.mkdir()
        (control / "controller.lock").touch()
        with patch.object(cli, "project_command") as remote:
            status_result = self.invoke("status", "fixture", "--watch")
            resume_result = self.invoke("resume", "fixture")

        self.assertEqual(status_result, 0)
        self.assertEqual(resume_result, 1)
        self.assertIn('"local_controller": "inactive"', self.output.getvalue())
        self.assertIn("controller lock is free", self.errors.getvalue())
        self.assertEqual(path.read_text(), original)
        remote.assert_not_called()

    def test_default_resume_detaches_and_retains_automatic_analysis(self):
        campaign = self.study / "paired"
        campaign.mkdir()
        (campaign / "plan.json").write_text("{}\n")
        with (
            patch.object(cli, "show_plan"),
            patch.object(cli, "launch_session", return_value=0) as launch,
            patch.object(cli, "run_local") as run,
        ):
            result = self.invoke("resume", "fixture", "--analyze", "--max-hours", "16")

        self.assertEqual(result, 0)
        self.assertTrue(launch.call_args.kwargs["analyze"])
        self.assertEqual(launch.call_args.kwargs["max_hours"], 16)
        self.assertEqual(
            launch.call_args.kwargs["requirements"],
            {"paired": self.study / "checks/required-pairs.json"},
        )
        run.assert_not_called()

    def test_server_resume_uses_local_driver_results_and_retains_detached_mode(self):
        driver_root = self.root / "driver results"
        driver_study = driver_root / "fixture-study"
        driver_study.mkdir(parents=True)
        with self.settings.open("a") as stream:
            stream.write(f'REMOTE_STUDIES_ROOT="{driver_root}"\n')

        def seed(study, snapshot, *, inputs):
            self.assertEqual(snapshot, driver_study)
            self.assertEqual(list(inputs), ["checks/required-pairs.json"])
            (study / "paired").mkdir()
            (study / "paired/plan.json").write_text("{}\n")

        with (
            patch.object(cli, "seed_local_campaigns", side_effect=seed),
            patch.object(cli, "show_plan"),
            patch.object(cli, "project_command") as remote,
            patch.object(cli, "launch_session", return_value=0) as launch,
        ):
            result = self.invoke("resume", "fixture", "--on-server")

        self.assertEqual(result, 0)
        self.assertTrue(launch.call_args.kwargs["on_server"])
        remote.assert_not_called()
        self.assertIn("client computer may disconnect", self.output.getvalue())

    def test_active_final_processing_blocks_resume_and_collection(self):
        (self.study / "status.json").write_text('{"state":"study_complete"}')
        with (
            patch.object(cli, "session_active", return_value=True),
            patch.object(cli, "project_command") as remote,
            patch.object(cli, "launch_session") as launch,
        ):
            self.assertEqual(self.invoke("resume", "fixture"), 1)
            self.assertEqual(self.invoke("collect", "fixture"), 1)

        remote.assert_not_called()
        launch.assert_not_called()

    def test_status_watch_continues_through_detached_analysis(self):
        (self.study / "status.json").write_text('{"state":"study_complete"}')
        with (
            patch.object(
                cli,
                "session_status",
                side_effect=[
                    {"active": True, "phase": "analysis"},
                    {"active": False, "phase": "finished", "quality": "inconclusive"},
                ],
            ),
            patch.object(cli.time, "sleep") as sleep,
        ):
            self.assertEqual(self.invoke("status", "fixture", "--watch"), 0)

        sleep.assert_called_once_with(5)
        self.assertIn('"phase": "analysis"', self.output.getvalue())
        self.assertIn('"quality": "inconclusive"', self.output.getvalue())

    def test_invalid_window_is_rejected_by_argument_parser(self):
        for value in ("0", "-2", "nan", "inf"):
            with self.subTest(value=value), self.assertRaises(SystemExit) as error:
                self.invoke("resume", "fixture", "--max-hours", value)

            self.assertEqual(error.exception.code, 2)

    def test_server_bootstrap_commands_use_the_same_guarded_operations(self):
        with patch.object(cli, "project_command") as operation:
            for action in ("connect", "deploy", "remote-setup", "smoke"):
                with self.subTest(action=action):
                    self.assertEqual(self.invoke(action, "fixture"), 0)
                    self.assertEqual(operation.call_args.args[1], action)

    def test_smoke_does_not_start_while_the_selected_workflow_is_active(self):
        with (
            patch.object(cli, "session_active", return_value=True),
            patch.object(cli, "project_command") as operation,
        ):
            result = self.invoke("smoke", "fixture")

        self.assertEqual(result, 1)
        self.assertIn("active study workflow", self.errors.getvalue())
        operation.assert_not_called()

    def test_prepare_installs_then_registers_a_named_fresh_instance(self):
        profile = load_catalog(self.root)["fixture"]
        identifier = "fixture-20261103"
        fresh = replace(
            profile,
            id=identifier,
            directory=identifier,
            local_directory=identifier,
            requirements={"paired": "checks/paired-required-pairs.json"},
        )
        archive = self.root / "prepared.tar.gz"
        with (
            patch.object(cli, "prepare_study", return_value=(fresh, archive)),
            patch.object(cli, "project_command") as operation,
        ):
            self.assertEqual(self.invoke("prepare", "fixture"), 0)

        self.assertEqual(operation.call_args.args[1], "install")
        self.assertEqual(operation.call_args.kwargs["spec"], str(archive))
        self.assertIn(f"./scripts/study plan {identifier}", self.output.getvalue())
        self.assertIn(
            f"./scripts/study resume {identifier} --analyze", self.output.getvalue()
        )
        self.assertEqual(self.invoke("status", identifier), 0)
        self.assertIn(identifier, self.output.getvalue())

    def test_failed_install_does_not_publish_a_usable_instance(self):
        profile = load_catalog(self.root)["fixture"]
        fresh = replace(profile, id="fixture-failed", directory="fixture-failed")
        with (
            patch.object(
                cli, "prepare_study", return_value=(fresh, self.root / "archive.tar.gz")
            ),
            patch.object(
                cli,
                "project_command",
                side_effect=subprocess.CalledProcessError(1, "install"),
            ),
        ):
            self.assertEqual(self.invoke("prepare", "fixture"), 1)

        self.assertFalse(
            (self.root / "results/study-instances/fixture-failed.json").exists()
        )

    def test_source_prepare_skips_retained_requirements_and_reports_gpu_prerequisites(
        self,
    ):
        catalog = self.root / "configs/studies.toml"
        catalog.write_text(
            catalog.read_text().replace(
                "[studies.fixture]\n", "[studies.fixture]\nprepare_enabled = true\n"
            )
            + "[studies.fixture.preparation_specs]\n"
            + 'paired = "configs/agreed.toml"\n'
        )
        profile = load_catalog(self.root)["fixture"]
        fresh = replace(
            profile,
            id="fixture-source-prepared",
            directory="fixture-source-prepared",
            local_directory="fixture-source-prepared",
            requirements={"paired": "checks/paired-required-pairs.json"},
            prepare_enabled=False,
            preparation_specs={},
        )
        with (
            patch.object(cli, "quality_requirements") as retained_requirements,
            patch.object(
                cli, "prepare_study", return_value=(fresh, self.root / "archive.tar.gz")
            ) as prepare,
            patch.object(cli, "project_command") as operation,
            patch.object(cli, "launch_session") as launch,
        ):
            self.assertEqual(self.invoke("prepare", "fixture"), 0)

        retained_requirements.assert_not_called()
        self.assertEqual(prepare.call_args.args[3], {})
        self.assertEqual(operation.call_args.args[1], "install")
        launch.assert_not_called()
        printed = self.output.getvalue()
        self.assertIn("CPU-frozen inputs only", printed)
        self.assertLess(
            printed.index("actual-manifest preparation"), printed.index("resume")
        )

    def test_collected_analysis_verifies_snapshot_before_workflow(self):
        self.analysis_copies()
        actions = []
        with (
            patch.object(
                cli, "run_local", side_effect=lambda *a: actions.append("verify")
            ),
            patch.object(
                cli.workflows, "analyze", side_effect=lambda *a: actions.append(a) or 3
            ),
        ):
            result = self.invoke("analyze", "fixture")

        self.assertEqual(result, 3)
        self.assertEqual(actions[0], "verify")
        self.assertEqual(actions[1][1], {"paired": self.study / "evidence/paired"})
        self.assertEqual(
            actions[1][3], {"paired": self.study / "evidence/checks/required-pairs.json"}
        )

    def test_missing_declared_quality_requirements_block_analysis(self):
        (self.study / "checks/required-pairs.json").unlink()
        with patch.object(cli.workflows, "analyze") as analyze:
            result = self.invoke("analyze", "fixture")

        self.assertEqual(result, 1)
        self.assertIn(
            "Required quality comparison file is missing", self.errors.getvalue()
        )
        analyze.assert_not_called()

    def test_completed_analysis_uses_current_checkpoints_instead_of_old_snapshot(self):
        self.analysis_copies(working=(("r001", "accepted\n"),))
        campaign = self.study / "paired"
        (self.study / "status.json").write_text('{"state":"study_complete"}')
        with (
            patch.object(cli, "run_local") as verify,
            patch.object(cli.workflows, "analyze", return_value=0) as analyze,
        ):
            self.assertEqual(self.invoke("analyze", "fixture"), 0)

        verify.assert_called_once()
        self.assertEqual(analyze.call_args.args[1], {"paired": campaign})
        self.assertEqual(
            analyze.call_args.args[3], {"paired": self.study / "checks/required-pairs.json"}
        )

    def test_repeated_collection_analysis_uses_the_snapshot_with_later_attempts(self):
        evidence = self.analysis_copies(
            working=(("r001", "accepted\n"),),
            snapshot=(("r001", "accepted\n"),),
        )

        def collect(root, action, profile, env_file):
            self.assertEqual(action, "collect")
            attempt = evidence / "paired/attempts/r002/attempt-0001"
            attempt.mkdir(parents=True)
            (attempt / "status.json").write_text("accepted later\n")

        with (
            patch.object(cli, "project_command", side_effect=collect),
            patch.object(cli, "run_local") as verify,
            patch.object(cli.workflows, "analyze", return_value=0) as analyze,
        ):
            self.assertEqual(self.invoke("collect", "fixture"), 0)
            self.assertEqual(self.invoke("analyze", "fixture"), 0)

        verify.assert_called_once()
        self.assertEqual(analyze.call_args.args[1], {"paired": evidence / "paired"})
        self.assertFalse((self.study / "paired/attempts/r002").exists())

    def test_conflicting_histories_require_an_explicit_source(self):
        evidence = self.analysis_copies(
            working=(("r001", "original\n"),),
            snapshot=(("r001", "changed\n"),),
        )
        with (
            patch.object(cli, "run_local"),
            patch.object(cli.workflows, "analyze", return_value=0) as analyze,
        ):
            self.assertEqual(self.invoke("analyze", "fixture"), 1)
            analyze.assert_not_called()

            self.assertEqual(
                self.invoke("analyze", "fixture", "--source", "snapshot"), 0
            )

        self.assertIn("attempt histories differ", self.errors.getvalue())
        self.assertEqual(analyze.call_args.args[1], {"paired": evidence / "paired"})

    def test_working_retry_and_empty_unfinished_attempt_remain_visible(self):
        self.analysis_copies(
            working=(("r001", "failed\n"),),
            snapshot=(("r001", "failed\n"),),
        )
        retry = self.study / "paired/attempts/r001/attempt-0002"
        retry.mkdir()
        with (
            patch.object(cli, "run_local"),
            patch.object(cli.workflows, "analyze", return_value=0) as analyze,
        ):
            self.assertEqual(self.invoke("analyze", "fixture"), 0)
            self.assertEqual(
                analyze.call_args.args[1], {"paired": self.study / "paired"}
            )

            (retry / "status.json").write_text("accepted retry\n")
            self.assertEqual(self.invoke("analyze", "fixture"), 0)

        self.assertEqual(analyze.call_args.args[1], {"paired": self.study / "paired"})
        self.assertEqual(
            (self.study / "paired/attempts/r001/attempt-0001/status.json").read_text(),
            "failed\n",
        )

    def test_divergent_histories_and_different_plans_are_not_combined(self):
        evidence = self.analysis_copies(
            working=(("r001", "accepted\n"),),
            snapshot=(("r002", "accepted\n"),),
        )
        with (
            patch.object(cli, "run_local"),
            patch.object(cli.workflows, "analyze") as analyze,
        ):
            self.assertEqual(self.invoke("analyze", "fixture"), 1)
            (evidence / "paired/plan.json").write_text('{"another":"campaign"}\n')
            self.assertEqual(self.invoke("analyze", "fixture"), 1)

        analyze.assert_not_called()
        self.assertIn("attempt histories differ", self.errors.getvalue())
        self.assertIn("plans differ", self.errors.getvalue())

    def test_failed_snapshot_verification_does_not_fall_back_to_working_copy(self):
        self.analysis_copies(working=(("r001", "accepted\n"),))
        with (
            patch.object(
                cli, "run_local", side_effect=subprocess.CalledProcessError(1, "verify")
            ),
            patch.object(cli.workflows, "analyze") as analyze,
        ):
            self.assertEqual(self.invoke("analyze", "fixture"), 1)

        analyze.assert_not_called()

    def test_working_source_never_uses_snapshot_requirements(self):
        self.analysis_copies()
        requirement = self.study / "evidence/checks/required-pairs.json"
        requirement.write_text('{"snapshot":"declaration"}\n')
        with (
            patch.object(cli, "run_local") as verify,
            patch.object(cli.workflows, "analyze", return_value=0) as analyze,
        ):
            self.assertEqual(self.invoke("analyze", "fixture", "--source", "working"), 0)

        verify.assert_not_called()
        self.assertEqual(analyze.call_args.args[1], {"paired": self.study / "paired"})
        self.assertEqual(
            analyze.call_args.args[3], {"paired": self.study / "checks/required-pairs.json"}
        )

    def test_snapshot_source_requires_its_own_declared_comparisons(self):
        evidence = self.analysis_copies()
        (evidence / "checks/required-pairs.json").unlink()
        with (
            patch.object(cli, "run_local"),
            patch.object(cli.workflows, "analyze") as analyze,
        ):
            self.assertEqual(self.invoke("analyze", "fixture", "--source", "snapshot"), 1)

        analyze.assert_not_called()
        self.assertIn("evidence/checks/required-pairs.json", self.errors.getvalue())

    def test_requested_snapshot_must_exist_and_working_source_must_be_stopped(self):
        with patch.object(cli.workflows, "analyze") as analyze:
            self.assertEqual(self.invoke("analyze", "fixture", "--source", "snapshot"), 1)
            (self.study / "status.json").write_text('{"state":"running"}')
            self.assertEqual(self.invoke("analyze", "fixture", "--source", "working"), 1)

        analyze.assert_not_called()

    def test_analysis_prefers_snapshot_bound_quality_requirements(self):
        requirement = self.study / "evidence/checks/required-pairs.json"
        requirement.parent.mkdir(parents=True)
        requirement.write_text("{}\n")
        (self.study / "checks/required-pairs.json").unlink()
        with (
            patch.object(cli, "run_local"),
            patch.object(cli.workflows, "analyze", return_value=0) as analyze,
        ):
            result = self.invoke("analyze", "fixture")

        self.assertEqual(result, 0)
        self.assertEqual(analyze.call_args.args[3], {"paired": requirement})

    def test_live_working_campaign_analysis_is_blocked_without_snapshot(self):
        (self.study / "status.json").write_text('{"state":"running"}')
        with patch.object(cli.workflows, "analyze") as analyze:
            result = self.invoke("analyze", "fixture")

        self.assertEqual(result, 1)
        self.assertIn("working campaigns are still changing", self.errors.getvalue())
        analyze.assert_not_called()

    def test_doctor_reports_missing_campaign_plans_for_analysis(self):
        with patch.object(cli.importlib.util, "find_spec", return_value=object()):
            result = self.invoke("doctor", "fixture")

        self.assertEqual(result, 1)
        self.assertIn("MISSING", self.output.getvalue())
        self.assertIn("paired/plan.json", self.output.getvalue())

    def test_doctor_prepare_checks_source_inputs_without_retained_campaigns(self):
        catalog = self.root / "configs/studies.toml"
        catalog.write_text(
            catalog.read_text().replace(
                "[studies.fixture]\n", "[studies.fixture]\nprepare_enabled = true\n"
            )
            + "[studies.fixture.preparation_specs]\n"
            + 'paired = "configs/agreed.toml"\n'
        )
        with self.settings.open("a") as stream:
            stream.write('WORKER_PYTHON="/shared/worker/bin/python"\n')

        (self.root / "configs/agreed.toml").write_text(
            'base_config = "base.toml"\n'
            'analysis_plan = "analysis.json"\n'
            "[[conditions]]\n"
            'manifest = "workload.json"\n'
        )
        for name in ("base.toml", "analysis.json", "workload.json"):
            (self.root / "configs" / name).write_text("{}\n")

        with (
            patch.object(cli, "quality_requirements") as retained,
            patch.object(cli, "project_command") as remote,
        ):
            self.assertEqual(
                self.invoke("doctor", "fixture", "--workflow", "prepare"), 0
            )

            (self.root / "configs/workload.json").unlink()
            self.assertEqual(
                self.invoke("doctor", "fixture", "--workflow", "prepare"), 1
            )

        retained.assert_not_called()
        remote.assert_not_called()
        self.assertIn("MISSING", self.output.getvalue())
        self.assertIn("workload.json", self.output.getvalue())
        self.assertNotIn("paired/plan.json", self.output.getvalue())
        self.assertIn("Shared specification inputs only", self.output.getvalue())

    def test_explicit_requirements_override_study_default(self):
        alternate = self.root / "reviewed requirements.json"
        alternate.write_text("{}\n")
        with patch.object(cli.workflows, "analyze", return_value=0) as analyze:
            result = self.invoke(
                "analyze",
                "fixture",
                "--requirements",
                f"paired={alternate}",
            )

        self.assertEqual(result, 0)
        self.assertEqual(analyze.call_args.args[3], {"paired": alternate})

    def test_freeze_rejects_relative_server_spec_and_unregistered_campaign(self):
        with patch.object(cli, "project_command") as remote:
            relative = self.invoke(
                "freeze",
                "fixture",
                "--campaign",
                "paired",
                "--spec",
                "local.toml",
            )
            unknown = self.invoke(
                "freeze",
                "fixture",
                "--campaign",
                "unknown",
                "--spec",
                "/new/spec.toml",
            )

        self.assertEqual((relative, unknown), (1, 1))
        remote.assert_not_called()

    def test_unknown_study_fails_before_personal_settings_are_read(self):
        self.settings.unlink()

        result = self.invoke("resume", "unknown")

        self.assertEqual(result, 1)
        self.assertIn("Unknown study: unknown", self.errors.getvalue())

    def test_doctor_without_study_is_local_and_needs_no_personal_settings(self):
        self.settings.unlink()
        with patch.object(cli.importlib.util, "find_spec", return_value=object()):
            result = self.invoke("doctor")

        self.assertEqual(result, 0)
        self.assertIn("Local checks only", self.output.getvalue())

    def test_repo_launcher_runs_without_reinstalling_console_entry(self):
        result = subprocess.run(
            [str(ROOT / "scripts/study"), "studies"],
            cwd=self.root,
            capture_output=True,
            text=True,
            check=True,
        )

        self.assertIn("principal: Complete FP16", result.stdout)
        self.assertEqual(load_catalog(ROOT)["af"].campaigns, ("natural-partition",))
