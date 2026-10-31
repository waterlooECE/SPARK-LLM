import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from scripts.build_report import (
    OBSERVATIONS,
    ROOT,
    checked_export,
    checked_observations,
    prepare_report,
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
                path.relative_to(self.export)
                .as_posix(): hashlib.sha256(path.read_bytes())
                .hexdigest()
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
        self.assertEqual(
            before,
            {
                str(path): path.read_bytes()
                for path in self.export.rglob("*")
                if path.is_file()
            },
        )

    def test_source_only_report_and_existing_output(self):
        source = prepare_report(self.root / "report", [])

        self.assertTrue((source / "docs/report/report.tex").is_file())
        self.assertFalse((source / "docs/report/generated/campaigns.tex").exists())
        self.assertTrue((source / OBSERVATIONS).is_file())
        values = (source / "docs/report/generated/observations/values.tex").read_text()

        self.assertIn(r"\newcommand{\ObservedConditions}{18}", values)
        self.assertIn(r"\newcommand{\HighReduction}{11.4}", values)
        times = (
            source / "docs/report/generated/observations/observed-runtime.tex"
        ).read_text()

        self.assertIn("High & 2 & 554.2 & 554.4 & -0.1", times)
        with self.assertRaises(FileExistsError):
            prepare_report(self.root / "report", [])

    def test_observations_reject_tampering_and_incomplete_repetitions(self):
        original = json.loads((ROOT / OBSERVATIONS).read_text())
        path = self.root / "observations.json"
        for fault in (
            "changed_value",
            "missing_cell",
            "wrong_throughput",
            "missing_provenance",
        ):
            data = json.loads(json.dumps(original))

            if fault == "missing_cell":
                data["observations"].pop()
            elif fault == "missing_provenance":
                del data["provenance"]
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
