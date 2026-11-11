"""An inconclusive quality verdict must never hide incomplete processing."""

import copy
import json
from pathlib import Path
import tempfile
import unittest

from spark_llm_summarization.artifacts import file_sha256
from spark_llm_summarization.experiments.workflow_completion import (
    require_completed_workflow,
)


class WorkflowCompletionTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.study = Path(self.temporary.name)
        self.analysis = self.study / "analysis/completed"
        self.analysis.mkdir(parents=True)
        self.requirements = self.study / "requirements.json"
        self.requirements.write_text('{"comparisons": ["a-b"]}\n')
        self.requirements_sha256 = file_sha256(self.requirements)
        self.report_path = self.analysis / "quality-report.json"
        self.workflow = dict(
            active=False,
            state="complete",
            controller="study_complete",
            exit_code=3,
            quality="inconclusive",
            analysis_exit_code=3,
            analysis_output=str(self.analysis),
        )
        self.report = dict(
            campaign_id="frozen-campaign",
            campaign_complete=True,
            unscored_runs=[],
            acceptance=dict(
                requirements_sha256=self.requirements_sha256,
                status="inconclusive",
                structural_validation="pass",
                relative_output_preservation="inconclusive",
                required_comparisons=1,
                assessed_comparisons=1,
                comparisons=[
                    dict(
                        baseline_state="success",
                        candidate_state="success",
                        structural_validation="pass",
                        status="inconclusive",
                    )
                ],
            ),
        )
        self.analysis_record = dict(
            execution="complete",
            quality="inconclusive",
            exit_code=3,
            campaigns={
                "input-shape": dict(
                    export="complete",
                    quality=dict(
                        status="inconclusive",
                        exit_code=3,
                        requirements=str(self.requirements),
                        report=str(self.report_path),
                    ),
                )
            },
        )
        self.save()

    def save(self):
        self.report_path.write_text(json.dumps(self.report))
        (self.analysis / "workflow.json").write_text(json.dumps(self.analysis_record))

    def verify(self, workflow=None):
        return require_completed_workflow(
            self.study,
            self.workflow if workflow is None else workflow,
            campaign="input-shape",
            campaign_id="frozen-campaign",
            requirements_sha256=self.requirements_sha256,
            required_pairs=1,
        )

    def test_completed_inconclusive_processing_preserves_its_exact_verdict(self):
        before = copy.deepcopy(self.workflow)
        result = self.verify()
        self.assertIs(result, self.workflow)
        self.assertEqual(result, before)
        self.assertEqual(result["quality"], "inconclusive")
        self.assertEqual(result["exit_code"], 3)

    def test_failed_active_or_incomplete_processing_never_authorizes_handoff(self):
        for changes in (
            dict(active=True),
            dict(state="failed"),
            dict(exit_code=1),
            dict(controller="failed"),
            dict(quality="failed"),
        ):
            with self.subTest(changes=changes):
                with self.assertRaises(ValueError):
                    self.verify({**self.workflow, **changes})

    def test_missing_comparisons_or_failed_structure_never_authorizes_handoff(self):
        original = copy.deepcopy(self.report)
        for changes in (
            dict(assessed_comparisons=0),
            dict(structural_validation="fail"),
            dict(comparisons=[]),
            dict(requirements_sha256="changed"),
        ):
            self.report = copy.deepcopy(original)
            self.report["acceptance"].update(changes)
            self.save()
            with self.subTest(changes=changes):
                with self.assertRaises(ValueError):
                    self.verify()

    def test_failed_or_missing_comparison_partner_remains_blocking(self):
        for field, value in (
            ("baseline_state", "failed"),
            ("candidate_state", "pending"),
            ("structural_validation", "fail"),
            ("status", "fail"),
        ):
            original = copy.deepcopy(self.report)
            self.report["acceptance"]["comparisons"][0][field] = value
            self.save()
            with self.subTest(field=field):
                with self.assertRaises(ValueError):
                    self.verify()
            self.report = original

    def test_changed_requirements_and_wrong_campaign_are_rejected(self):
        self.requirements.write_text("changed")
        with self.assertRaises(ValueError):
            self.verify()

        self.requirements.write_text('{"comparisons": ["a-b"]}\n')
        self.report["campaign_id"] = "another-campaign"
        self.save()
        with self.assertRaises(ValueError):
            self.verify()

    def test_exit_zero_cannot_relabel_an_inconclusive_or_failed_quality_result(self):
        for quality in ("inconclusive", "failed"):
            with self.subTest(quality=quality):
                with self.assertRaises(ValueError):
                    self.verify({**self.workflow, "exit_code": 0, "quality": quality})

        successful = dict(
            state="complete",
            active=False,
            controller="study_complete",
            exit_code=0,
            quality="pass",
            analysis_exit_code=0,
        )
        self.assertIs(self.verify(successful), successful)

    def test_unscored_work_and_outside_analysis_are_rejected(self):
        self.report["unscored_runs"] = [dict(state="unfinished")]
        self.save()
        with self.assertRaises(ValueError):
            self.verify()

        self.report["unscored_runs"] = []
        self.save()
        with self.assertRaises(ValueError):
            self.verify({**self.workflow, "analysis_output": str(self.study.parent)})
