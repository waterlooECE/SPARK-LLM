"""Check offline orchestration, evidence preservation and quality exit decisions."""

import json
from pathlib import Path
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from spark_llm_summarization.artifacts import file_sha256
from spark_llm_summarization.experiments.bundles import create_bundle
from spark_llm_summarization.experiments.workflows import (
    analyze,
    publication,
    reproduce,
)


class StudyWorkflowTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="study workflow ")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.output = self.root / "results/reproduced study"
        self.saved = self.root / "evidence/saved"
        self.source = self.saved / "analysis-source"
        self.source.mkdir(parents=True)
        package = self.source / "src/saved.py"
        package.parent.mkdir()
        package.write_text("saved_source = True\n")
        (self.saved / "analysis-source-hashes.json").write_text(
            json.dumps({"src/saved.py": file_sha256(package)})
        )
        scripts = self.source / "scripts"
        scripts.mkdir()
        hashes = {}
        for name in ("export_results.py", "validate_summaries.py", "analyze_study.py"):
            script = scripts / name
            script.write_text(f"# Saved {name}\n")
            hashes[f"scripts/{name}"] = file_sha256(script)

        (self.saved / "analysis-entrypoints.json").write_text(json.dumps(hashes))
        self.metadata = dict(
            analysis_source="evidence/saved/analysis-source",
            provenance="evidence/saved/analysis-provenance.json",
            campaigns={},
        )
        for name in ("principal", "natural"):
            raw = self.root / "raw inputs" / name
            raw.mkdir(parents=True)
            (raw / "observation.txt").write_text(f"Retained {name} measurement\n")
            archive = self.saved / f"{name}.tar.gz"
            create_bundle(raw, archive)
            requirements = self.root / "configs/quality" / f"{name}.json"
            requirements.parent.mkdir(parents=True, exist_ok=True)
            requirements.write_text("{}\n")
            self.metadata["campaigns"][name] = dict(
                archive=str(archive.relative_to(self.root)),
                requirements=str(requirements.relative_to(self.root)),
            )

        reference = self.root / "expected-runs.csv"
        reference.write_text("run_id,seconds\nr001,12\n")
        (self.saved / "analysis-provenance.json").write_text(
            json.dumps(
                {
                    "output_files": {
                        "runs.csv": file_sha256(reference),
                        "source-hashes.json": "old source snapshot identity",
                    }
                }
            )
        )
        self.profile = SimpleNamespace(id="principal", reproduction=self.metadata)
        self.quality_status = "inconclusive"
        self.corrupt_diagnostics = False

    def fake_process(self, command, **kwargs):
        script = Path(command[1]).name
        if script == "analyze.py":
            destination = Path(command[command.index("--output") + 1])
            destination.parent.mkdir(parents=True)
            destination.write_text("native stage evidence\n")
        elif script == "analyze_study.py":
            root = Path(command[command.index("--analysis-root") + 1])
            destination = root / "diagnostics"
            destination.mkdir()
            content = (
                "changed\n" if self.corrupt_diagnostics else "run_id,seconds\nr001,12\n"
            )
            (destination / "runs.csv").write_text(content)
            (destination / "source-hashes.json").write_text(
                "new source snapshot identity"
            )
        elif "--output" in command:
            destination = Path(command[command.index("--output") + 1])
            destination.mkdir(parents=True)
            if script == "validate_summaries.py":
                report = {}
                if "--requirements" in command:
                    report["acceptance"] = {"status": self.quality_status}

                (destination / "quality-report.json").write_text(json.dumps(report))
                if "--requirements" in command:
                    code = {"pass": 0, "fail": 1, "inconclusive": 3}[
                        self.quality_status
                    ]
                    return subprocess.CompletedProcess(command, code)

        return subprocess.CompletedProcess(command, 0)

    def single_cohort_profile(self):
        script = self.source / "analyze.py"
        script.write_text("retained_analyzer = True\n")
        expected = self.saved / "stage-diagnostics.json"
        expected.write_text("native stage evidence\n")
        provenance = self.saved / "validation.json"
        provenance.write_text(
            json.dumps(
                {
                    "files_sha256": {
                        "analysis-source/analyze.py": file_sha256(script),
                        "stage-diagnostics.json": file_sha256(expected),
                    }
                }
            )
        )
        metadata = dict(
            kind="execution_policy",
            evidence="evidence/saved",
            analysis_source="evidence/saved/analysis-source",
            provenance="evidence/saved/validation.json",
            campaigns={"principal": self.metadata["campaigns"]["principal"]},
        )
        return SimpleNamespace(id="execution-policy", reproduction=metadata)

    def test_single_cohort_reuses_frozen_exporter_and_checks_saved_diagnostics(self):
        profile = self.single_cohort_profile()
        self.quality_status = "pass"

        with patch(
            "spark_llm_summarization.experiments.workflows.subprocess.run",
            side_effect=self.fake_process,
        ) as run:
            result = reproduce(self.root, profile, self.output)

        receipt = json.loads((self.output / "workflow.json").read_text())
        self.assertEqual(result, 0)
        self.assertEqual(receipt["reproduction"], "matched")
        self.assertEqual(receipt["quality"], "pass")
        self.assertEqual(receipt["compared_scientific_files"], 1)
        self.assertEqual(run.call_count, 3)
        exporter = Path(run.call_args_list[0].args[0][1])
        self.assertEqual(
            exporter,
            self.output / "evidence/principal/source/scripts/export_results.py",
        )
        self.assertTrue((self.output / "diagnostics/stage-diagnostics.json").is_file())

    def test_single_cohort_changed_saved_analyzer_stops_before_extraction(self):
        profile = self.single_cohort_profile()
        (self.source / "analyze.py").write_text("changed_analyzer = True\n")

        with patch(
            "spark_llm_summarization.experiments.workflows.subprocess.run"
        ) as run:
            with self.assertRaisesRegex(
                ValueError, "analysis source is missing or changed"
            ):
                reproduce(self.root, profile, self.output)

        self.assertFalse(self.output.exists())
        run.assert_not_called()

    def test_chunk_reproduction_requires_original_review_evidence(self):
        module = (
            self.root / "src/spark_llm_summarization/experiments/chunk_size_review.py"
        )
        module.parent.mkdir(parents=True)
        module.write_text("retained_reviewer = True\n")
        provenance = self.saved / "chunk-provenance.json"
        provenance.write_text(json.dumps({"source_sha256": file_sha256(module)}))
        review = self.root / "results/control/review.json"
        review.parent.mkdir(parents=True)
        review.write_text(
            json.dumps(
                {
                    "format_version": 1,
                    "campaign_id": "a" * 20,
                    "conditions": [
                        {"condition_id": "unavailable", "reason": "Capacity failure"}
                    ],
                    "evidence": [
                        {"path": "evidence/capacity.json", "sha256": "b" * 64}
                    ],
                }
            )
        )
        metadata = dict(
            kind="chunk_size",
            evidence="evidence/saved",
            provenance="evidence/saved/chunk-provenance.json",
            deferrals="results/control/review.json",
            campaigns={"principal": self.metadata["campaigns"]["principal"]},
        )
        profile = SimpleNamespace(id="chunk-size", reproduction=metadata)

        with patch(
            "spark_llm_summarization.experiments.workflows.subprocess.run"
        ) as run:
            with self.assertRaises(FileNotFoundError):
                reproduce(self.root, profile, self.output)

        self.assertFalse(self.output.exists())
        run.assert_not_called()

    def test_reproduction_continues_after_inconclusive_quality_and_matches_outputs(
        self,
    ):
        archives_before = {
            path: path.read_bytes() for path in self.saved.glob("*.tar.gz")
        }
        with patch(
            "spark_llm_summarization.experiments.workflows.subprocess.run",
            side_effect=self.fake_process,
        ) as run:
            result = reproduce(self.root, self.profile, self.output)

        receipt = json.loads((self.output / "workflow.json").read_text())
        self.assertEqual(result, 3)
        self.assertEqual(receipt["execution"], "complete")
        self.assertEqual(receipt["reproduction"], "matched")
        self.assertEqual(receipt["quality"], "inconclusive")
        self.assertEqual(receipt["compared_scientific_files"], 1)
        self.assertEqual(run.call_count, 5)
        self.assertEqual(
            [step["exit_code"] for step in receipt["steps"]], [0, 3, 0, 3, 0]
        )
        for call in run.call_args_list:
            self.assertEqual(call.kwargs["env"]["PYTHONDONTWRITEBYTECODE"], "1")
            self.assertEqual(call.kwargs["env"]["PYTHONPATH"], str(self.source / "src"))

        for path, original in archives_before.items():
            self.assertEqual(path.read_bytes(), original)

    def test_changed_archive_is_rejected_before_output_or_subprocess(self):
        archive = self.saved / "natural.tar.gz"
        archive.write_bytes(archive.read_bytes() + b"changed")

        with patch(
            "spark_llm_summarization.experiments.workflows.subprocess.run"
        ) as run:
            with self.assertRaisesRegex(ValueError, "Archive SHA-256 differs"):
                reproduce(self.root, self.profile, self.output)

        self.assertFalse(self.output.exists())
        run.assert_not_called()

    def test_missing_archive_is_rejected_before_output_or_subprocess(self):
        (self.saved / "natural.tar.gz").unlink()

        with patch(
            "spark_llm_summarization.experiments.workflows.subprocess.run"
        ) as run:
            with self.assertRaises(FileNotFoundError):
                reproduce(self.root, self.profile, self.output)

        self.assertFalse(self.output.exists())
        run.assert_not_called()

    def test_changed_frozen_source_is_rejected_before_any_execution(self):
        (self.source / "src/saved.py").write_text("changed_source = True\n")

        with patch(
            "spark_llm_summarization.experiments.workflows.subprocess.run"
        ) as run:
            with self.assertRaisesRegex(ValueError, "missing, changed or unsafe"):
                reproduce(self.root, self.profile, self.output)

        self.assertFalse(self.output.exists())
        run.assert_not_called()

    def test_changed_scientific_output_is_recorded_as_reproduction_failure(self):
        self.corrupt_diagnostics = True
        with patch(
            "spark_llm_summarization.experiments.workflows.subprocess.run",
            side_effect=self.fake_process,
        ):
            with self.assertRaisesRegex(ValueError, "missing, changed or unsafe"):
                reproduce(self.root, self.profile, self.output)

        receipt = json.loads((self.output / "workflow.json").read_text())
        self.assertEqual(receipt["execution"], "failed")
        self.assertEqual(receipt["reproduction"], "failed")
        self.assertTrue((self.output / "natural-quality/quality-report.json").is_file())

    def test_collected_analysis_without_requirements_does_not_claim_quality_pass(self):
        campaign = self.root / "results/collected/af"
        campaign.mkdir(parents=True)
        (campaign / "plan.json").write_text("{}\n")
        with patch(
            "spark_llm_summarization.experiments.workflows.subprocess.run",
            side_effect=self.fake_process,
        ) as run:
            result = analyze(self.root, {"af": campaign}, self.output)

        receipt = json.loads((self.output / "workflow.json").read_text())
        self.assertEqual(result, 0)
        self.assertEqual(receipt["execution"], "complete")
        self.assertEqual(receipt["quality"], "not_assessed")
        self.assertEqual(receipt["reproduction"], "not_assessed")
        self.assertNotIn("--requirements", run.call_args_list[-1].args[0])

    def test_declared_quality_fail_retains_exports_and_failure_decision(self):
        campaign = self.root / "results/collected/af"
        campaign.mkdir(parents=True)
        (campaign / "plan.json").write_text("{}\n")
        self.quality_status = "fail"
        requirement = self.root / "configs/quality/principal.json"
        with patch(
            "spark_llm_summarization.experiments.workflows.subprocess.run",
            side_effect=self.fake_process,
        ):
            result = analyze(
                self.root, {"af": campaign}, self.output, {"af": requirement}
            )

        receipt = json.loads((self.output / "workflow.json").read_text())
        self.assertEqual(result, 1)
        self.assertEqual(receipt["execution"], "complete")
        self.assertEqual(receipt["quality"], "fail")
        self.assertTrue((self.output / "af-export").is_dir())

    def test_existing_output_and_output_inside_campaign_are_rejected(self):
        campaign = self.root / "results/collected/af"
        campaign.mkdir(parents=True)
        (campaign / "plan.json").write_text("{}\n")
        self.output.mkdir(parents=True)
        marker = self.output / "keep.txt"
        marker.write_text("retain\n")

        with self.assertRaises(FileExistsError):
            analyze(self.root, {"af": campaign}, self.output)

        with self.assertRaisesRegex(ValueError, "outside retained inputs"):
            analyze(self.root, {"af": campaign}, campaign / "analysis")

        self.assertEqual(marker.read_text(), "retain\n")

    def test_generated_output_cannot_be_placed_in_repository_sources_or_metadata(self):
        with patch(
            "spark_llm_summarization.experiments.workflows.subprocess.run"
        ) as run:
            for name in ("tests", "research", ".github", ".git", ".agents", ".codex"):
                with self.subTest(directory=name):
                    with self.assertRaisesRegex(ValueError, "results/ or tmp/"):
                        publication(self.root, "assets", self.root / name / "generated")

        run.assert_not_called()

    def test_explicit_new_external_output_is_allowed(self):
        with tempfile.TemporaryDirectory(prefix="external study output ") as temporary:
            output = Path(temporary).resolve() / "new assets"
            with patch(
                "spark_llm_summarization.experiments.workflows.subprocess.run",
                side_effect=self.fake_process,
            ):
                result = publication(self.root, "assets", output)

            self.assertEqual(result, 0)
            self.assertTrue((output / "workflow.json").is_file())

    def test_publication_assets_are_written_only_under_new_output(self):
        tracked = self.root / "docs/report/figures/original.txt"
        tracked.parent.mkdir(parents=True)
        tracked.write_text("retained figure\n")
        with patch(
            "spark_llm_summarization.experiments.workflows.subprocess.run",
            side_effect=self.fake_process,
        ) as run:
            result = publication(self.root, "assets", self.output)

        self.assertEqual(result, 0)
        self.assertEqual(tracked.read_text(), "retained figure\n")
        self.assertEqual(
            run.call_args.args[0][-2:], ["--output", str(self.output / "assets")]
        )

    def test_subprocess_failure_is_recorded_and_stops_later_steps(self):
        with patch(
            "spark_llm_summarization.experiments.workflows.subprocess.run",
            return_value=subprocess.CompletedProcess([], 2),
        ) as run:
            with self.assertRaises(subprocess.CalledProcessError):
                reproduce(self.root, self.profile, self.output)

        receipt = json.loads((self.output / "workflow.json").read_text())
        self.assertEqual(receipt["execution"], "failed")
        self.assertEqual(receipt["steps"][0]["state"], "failed")
        self.assertEqual(run.call_count, 1)


if __name__ == "__main__":
    unittest.main()
