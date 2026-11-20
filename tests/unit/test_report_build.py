import hashlib
import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest.mock import patch

from scripts.build_report import (
    OBSERVATIONS,
    ROOT,
    STUDY_RESULTS,
    build_preview,
    checked_study_results,
    checked_export,
    checked_observations,
    prepare_report,
)

sys.path.insert(0, str(ROOT / "src"))

from spark_llm_summarization.report_figures import (
    FIGURE_DIRECTORY,
    FIGURE_INPUTS,
    checked_report_figures,
)


class ReportBuildTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="report build ")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.export = self.root / "export"
        (self.export / "tables").mkdir(parents=True)
        (self.export / "figures").mkdir()
        summary = dict(
            campaign_id="a" * 20,
            purpose="benchmark",
            complete=True,
            runs=[dict(run_id="r001-a", state="success")],
        )
        (self.export / "campaign-summary.json").write_text(json.dumps(summary))
        (self.export / "tables/conditions.tex").write_text("retained table bytes\n")
        (self.export / "figures/selected.pdf").write_bytes(b"retained figure bytes")
        self.save_provenance()

    def save_provenance(self, **overrides):
        provenance = dict(
            format_version=1,
            campaign_id="a" * 20,
            purpose="benchmark",
            complete=True,
            output_files={
                path.relative_to(self.export).as_posix(): hashlib.sha256(
                    path.read_bytes()
                ).hexdigest()
                for path in self.export.rglob("*")
                if path.is_file() and path.name != "provenance.json"
            },
        )
        provenance.update(overrides)
        (self.export / "provenance.json").write_text(json.dumps(provenance))

    def test_snapshot_preserves_assets_and_relative_report_inputs_without_modifying_export(
        self,
    ):
        before = {
            str(path): path.read_bytes()
            for path in self.export.rglob("*")
            if path.is_file()
        }
        source = prepare_report(self.root / "build", [("principal", self.export)])
        generated = source / "docs/report/generated"

        self.assertEqual(
            (generated / "principal/tables/conditions.tex").read_bytes(),
            b"retained table bytes\n",
        )
        self.assertEqual(
            (generated / "principal/figures/selected.pdf").read_bytes(),
            b"retained figure bytes",
        )
        self.assertIn(
            "generated/principal/tables/conditions.tex",
            (generated / "campaigns.tex").read_text(),
        )
        self.assertNotIn(str(self.root), (generated / "campaigns.tex").read_text())
        self.assertTrue((source / "docs/report/references.bib").is_file())
        self.assertTrue((source / "scripts/build_report.py").is_file())

        for path in (ROOT / FIGURE_DIRECTORY).iterdir():
            self.assertEqual(
                (source / FIGURE_DIRECTORY / path.name).read_bytes(), path.read_bytes()
            )

        self.assertEqual(
            before,
            {
                str(path): path.read_bytes()
                for path in self.export.rglob("*")
                if path.is_file()
            },
        )

    def test_versioned_exports_report_and_existing_output(self):
        source = prepare_report(self.root / "report", [])

        self.assertTrue((source / "docs/report/report.tex").is_file())
        self.assertTrue((source / "docs/report/generated/campaigns.tex").exists())
        self.assertTrue(
            (
                source / "docs/report/generated/execution-policy/provenance.json"
            ).is_file()
        )
        self.assertTrue((source / OBSERVATIONS).is_file())
        values = (source / "docs/report/generated/observations/values.tex").read_text()

        self.assertIn(r"\newcommand{\ObservedConditions}{18}", values)
        self.assertIn(r"\newcommand{\HighReduction}{8.3}", values)
        self.assertIn(r"\newcommand{\ObservedRuns}{54}", values)
        self.assertIn(r"\newcommand{\ObservedRepetitions}{3}", values)
        times = (
            source / "docs/report/generated/observations/observed-runtime.tex"
        ).read_text()

        self.assertIn("High & 2 & 556.4 & 567.8 & -0.1 [-2.6, 2.4]", times)
        self.assertTrue(
            (source / "docs/report/figures/tails-and-granularity.pdf").is_file()
        )
        self.assertFalse(
            (
                source / "docs/report/generated/observations/tails-and-granularity.pdf"
            ).exists()
        )
        with self.assertRaises(FileExistsError):
            prepare_report(self.root / "report", [])

    def test_team_snapshot_selects_team_source_and_shared_publication_assets(self):
        source = prepare_report(self.root / "team", [], report_name="report-human")
        report = source / "docs/report"

        self.assertEqual(
            (report / "report-human.tex").read_bytes(),
            (ROOT / "docs/report/report-human.tex").read_bytes(),
        )
        self.assertFalse((report / "report.tex").exists())
        self.assertTrue((report / "references.bib").is_file())
        self.assertTrue((report / "figures/tails-and-granularity.pdf").is_file())
        self.assertTrue((report / "generated/observations/values.tex").is_file())

    def test_preview_reuses_its_path_and_replaces_old_build_files(self):
        unrelated = self.root / "results/experiments/run.txt"
        unrelated.parent.mkdir(parents=True)
        unrelated.write_text("Retained experiment record.\n")
        versions = iter((b"first PDF", b"updated PDF", b"team PDF"))

        def compile_report(output, exports, *, report_name):
            pdf = output / "build" / f"{report_name}.pdf"
            pdf.parent.mkdir(parents=True)
            pdf.write_bytes(next(versions))
            return pdf

        with (
            patch("scripts.build_report.ROOT", self.root),
            patch("scripts.build_report.build_report", side_effect=compile_report),
        ):
            first = build_preview()
            stale = first.parent / "obsolete.log"
            stale.write_text("previous build")
            second = build_preview()
            team = build_preview(report_name="report-human")

        self.assertEqual(first, second)
        self.assertEqual(second, self.root / "results/report-preview/build/report.pdf")
        self.assertEqual(second.read_bytes(), b"updated PDF")
        self.assertEqual(
            team, self.root / "results/report-human-preview/build/report-human.pdf"
        )
        self.assertEqual(team.read_bytes(), b"team PDF")
        self.assertFalse(stale.exists())
        self.assertFalse((self.root / "results/report-preview-build").exists())
        self.assertEqual(unrelated.read_text(), "Retained experiment record.\n")

    def test_failed_preview_build_preserves_the_previous_pdf_and_receipt(self):
        preview = self.root / "results/report-preview"
        (preview / "build").mkdir(parents=True)
        (preview / "build/report.pdf").write_bytes(b"previous successful PDF")
        (preview / "build-manifest.json").write_text("previous build receipt")

        def failed_build(output, exports, *, report_name):
            output.mkdir()
            (output / "build.log").write_text("compiler failure")
            raise ValueError("Report compilation failed")

        with (
            patch("scripts.build_report.ROOT", self.root),
            patch("scripts.build_report.build_report", side_effect=failed_build),
            self.assertRaisesRegex(ValueError, "Report compilation failed"),
        ):
            build_preview()

        self.assertEqual(
            (preview / "build/report.pdf").read_bytes(), b"previous successful PDF"
        )
        self.assertEqual(
            (preview / "build-manifest.json").read_text(), "previous build receipt"
        )
        self.assertEqual(
            (self.root / "results/report-preview-build/build.log").read_text(),
            "compiler failure",
        )

    def test_preview_refuses_a_link_to_another_directory(self):
        target = self.root / "retained-records"
        target.mkdir()
        (target / "record.txt").write_text("Keep this record.\n")
        preview = self.root / "results/report-preview"
        preview.parent.mkdir()
        preview.symlink_to(target, target_is_directory=True)

        with (
            patch("scripts.build_report.ROOT", self.root),
            patch("scripts.build_report.build_report") as compiler,
            self.assertRaisesRegex(ValueError, "regular directory"),
        ):
            build_preview()

        compiler.assert_not_called()
        self.assertTrue(preview.is_symlink())
        self.assertEqual((target / "record.txt").read_text(), "Keep this record.\n")

    def test_execution_policy_table_keeps_all_pairs_and_the_negative_saving(self):
        source = prepare_report(self.root / "execution-policy", [])
        output = source / "docs/report/generated/execution-policy"
        table = (output / "execution-policy-pairs.tex").read_text()

        self.assertIn("1 & 387.04 & 386.83 & +0.21 & +0.05", table)
        self.assertIn("2 & 387.45 & 387.60 & -0.15 & -0.04", table)
        self.assertIn("3 & 394.42 & 385.73 & +8.69 & +2.20", table)
        self.assertIn(
            r"\newcommand{\ExecutionPolicyPairs}{3}",
            (output / "values.tex").read_text(),
        )

    def test_execution_policy_publication_rejects_missing_or_changed_outputs(self):
        from spark_llm_summarization.reporting import write_execution_policy_tables

        original = json.loads(
            (
                ROOT / "evidence/execution-policy/export/campaign-summary.json"
            ).read_text()
        )
        for fault in ("missing_pair", "changed_output", "changed_graph", "batched"):
            summary = json.loads(json.dumps(original))
            pairs = summary["execution_policy_comparisons"][0]["repetitions"]
            if fault == "missing_pair":
                pairs.pop()
            elif fault == "changed_output":
                pairs[1]["output_hashes_equal"] = False
            elif fault == "changed_graph":
                pairs[1]["processing_graph_equal"] = False
            else:
                pairs[1]["candidate"]["requested_chunk_width"] = 4

            with self.subTest(fault=fault), self.assertRaises(ValueError):
                write_execution_policy_tables(self.root / fault, summary)

    def test_complete_study_keeps_changed_text_inconclusive_in_generated_results(self):
        source = prepare_report(self.root / "completed-study", [])
        values = (source / "docs/report/generated/study/values.tex").read_text()

        self.assertIn(r"\newcommand{\StudyRuns}{84}", values)
        self.assertIn(r"\newcommand{\StudyQualityPairs}{102}", values)
        self.assertIn(r"\newcommand{\StudyIdenticalPairs}{75}", values)
        self.assertIn(r"\newcommand{\StudyChangedPairs}{27}", values)
        quality = (
            source / "docs/report/generated/study/batching-quality.tex"
        ).read_text()
        self.assertIn("Low & B & 19", quality)
        self.assertIn("-0.00222", quality)
        self.assertTrue((source / "src/spark_llm_summarization/reporting.py").is_file())
        self.assertTrue((source / "docs/report/figures/batching-runtime.pdf").is_file())
        self.assertFalse(
            (source / "docs/report/generated/study/batching-runtime.pdf").exists()
        )

    def test_report_figures_reject_stale_inputs_changed_assets_and_unsafe_scope(self):
        original = json.loads((ROOT / FIGURE_DIRECTORY / "provenance.json").read_text())

        for fault in (
            "input_changed",
            "figure_changed",
            "figure_missing",
            "unsafe_scope",
        ):
            root = self.root / fault
            figures = root / FIGURE_DIRECTORY
            shutil.copytree(ROOT / "docs/report", root / "docs/report")

            for name in FIGURE_INPUTS:
                target = root / name
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(ROOT / name, target)

            if fault == "input_changed":
                (root / FIGURE_INPUTS[0]).write_text("changed scientific observations")
            elif fault == "figure_changed":
                (figures / "tails-and-granularity.pdf").write_bytes(b"changed figure")
            elif fault == "figure_missing":
                (figures / "tails-and-granularity.pdf").unlink()
            else:
                manifest = json.loads(json.dumps(original))
                manifest["output_files"]["../outside.pdf"] = "0" * 64
                (figures / "provenance.json").write_text(json.dumps(manifest))

            with self.subTest(fault=fault), self.assertRaises(ValueError):
                checked_report_figures(root)

    def test_complete_study_rejects_missing_partner_and_changed_quality_decision(self):
        original = json.loads((ROOT / STUDY_RESULTS).read_text())
        path = self.root / "completed-study.json"
        for fault in ("missing_partner", "quality_pass", "changed_timing"):
            data = json.loads(json.dumps(original))
            if fault == "missing_partner":
                data["observations"].pop()
            elif fault == "quality_pass":
                data["quality"]["natural"]["acceptance"]["status"] = "pass"
            else:
                data["observations"][0]["complete_job_seconds"] += 1
            data["records_sha256"] = hashlib.sha256(
                json.dumps(
                    data["observations"], sort_keys=True, allow_nan=False
                ).encode()
            ).hexdigest()
            path.write_text(json.dumps(data))

            with self.subTest(fault=fault), self.assertRaises(ValueError):
                checked_study_results(path)

    def test_observations_reject_tampering_and_incomplete_repetitions(self):
        original = json.loads((ROOT / OBSERVATIONS).read_text())
        path = self.root / "observations.json"
        for fault in (
            "changed_value",
            "missing_cell",
            "wrong_throughput",
            "missing_provenance",
            "duplicate_repetition",
            "wrong_repetition_scope",
            "bad_phase_accounting",
            "changed_quality",
            "wrong_figure",
        ):
            data = json.loads(json.dumps(original))

            if fault == "missing_cell":
                data["observations"].pop()
            elif fault == "missing_provenance":
                del data["provenance"]
            elif fault == "duplicate_repetition":
                data["observations"][-1] = data["observations"][0]
            elif fault == "wrong_repetition_scope":
                data["repetitions"] = [1]
            elif fault == "bad_phase_accounting":
                data["observations"][0]["outside_execution_seconds"] += 100
            elif fault == "changed_quality":
                data["observations"][0]["rouge1_f1"] += 0.01
            elif fault == "wrong_figure":
                data["figure_sha256"]["tails-and-granularity.pdf"] = "0" * 64
            else:
                data["observations"][0]["complete_job_seconds"] += 100

            if fault != "changed_value":
                data["records_sha256"] = hashlib.sha256(
                    json.dumps(
                        data["observations"], sort_keys=True, allow_nan=False
                    ).encode()
                ).hexdigest()

            path.write_text(json.dumps(data))
            with self.subTest(fault=fault), self.assertRaises(ValueError):
                checked_observations(path)

    def test_development_incomplete_and_inconsistent_results_are_rejected_before_copying(
        self,
    ):
        for overrides in (
            dict(purpose="development_correctness"),
            dict(purpose="calibration"),
            dict(complete=False),
            dict(campaign_id="b" * 20),
        ):
            with self.subTest(overrides=overrides):
                self.save_provenance(**overrides)

                with self.assertRaises(ValueError):
                    prepare_report(self.root / "invalid", [("principal", self.export)])

                self.assertFalse((self.root / "invalid").exists())

        summary = json.loads((self.export / "campaign-summary.json").read_text())
        summary["runs"][0]["state"] = "failed"
        (self.export / "campaign-summary.json").write_text(json.dumps(summary))
        self.save_provenance()

        with self.assertRaises(ValueError):
            checked_export(self.export)

    def test_changed_missing_and_unsafe_assets_are_rejected(self):
        table = self.export / "tables/conditions.tex"
        table.write_text("altered values")

        with self.assertRaises(ValueError):
            checked_export(self.export)

        table.unlink()

        with self.assertRaises(ValueError):
            checked_export(self.export)

        table.write_text("restored table")
        self.save_provenance()
        provenance = json.loads((self.export / "provenance.json").read_text())
        provenance["output_files"]["../outside"] = "0" * 64
        (self.export / "provenance.json").write_text(json.dumps(provenance))

        with self.assertRaises(ValueError):
            checked_export(self.export)

    def test_labels_and_output_cannot_overwrite_or_enter_an_export(self):
        for exports in (
            [("../bad", self.export)],
            [("principal", self.export), ("principal", self.export)],
        ):
            with self.assertRaises(ValueError):
                prepare_report(self.root / "invalid", exports)

        with self.assertRaises(ValueError):
            prepare_report(self.export / "build", [("principal", self.export)])

        self.assertFalse((self.export / "build").exists())


if __name__ == "__main__":
    unittest.main()
